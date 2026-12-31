use std::collections::BTreeSet;
use std::sync::Arc;

use cel::common::ast::{CallExpr, EntryExpr, Expr, LiteralValue};
use cel::common::types::{CelBool, STRING_TYPE};
use cel::common::value::{CowVal, Val};
use cel::parser::Expression;
use cel::{Context, Env, ExecutionError, RuntimeOptions, Value};

use crate::contract::{Direction, Records, Rule, RuleMode};
use crate::error::{Result, SchemaRegError};

#[cfg(feature = "avro")]
mod avro;
#[cfg(feature = "json")]
mod json;
#[cfg(feature = "protobuf")]
mod protobuf;

/// Upper bound on the expressions of one rule set together.
const MAX_EXPR_BYTES: usize = 64 * 1024;

/// Nesting limit of an expression. Evaluating the deepest one allowed takes
/// under 256 KiB of stack in a release build and under 2 MiB in a debug build,
/// which is what an async worker has.
const MAX_EXPR_DEPTH: u16 = 24;

/// Stack of the compiling thread: the parser needs up to 512 KiB a level in a
/// debug build.
const COMPILE_STACK_BYTES: usize = 32 * 1024 * 1024;

/// Compiled size limit of one regular expression.
const MAX_REGEX_BYTES: usize = 1024 * 1024;

/// Comprehension steps one record may take per expression.
const MAX_ITERATIONS: u64 = 100_000;

/// Confluent's switch for expressions that contain a `;` of their own.
const IGNORE_GUARD_SEPARATOR: &str = "cel.ignore.guard.separator";

const MESSAGE: &str = "message";

/// The names that need CEL's time types.
const TIME_NAMES: [&str; 3] = ["now", "timestamp", "duration"];

/// Type names, which an expression refers to like variables: `type(x) == int`.
const TYPE_NAMES: [&str; 10] = [
    "bool",
    "bytes",
    "double",
    "int",
    "list",
    "map",
    "null_type",
    "string",
    "type",
    "uint",
];

const FALSE: &str = "the condition is false";

/// The conditions to run on every record of one schema and direction.
#[derive(Default)]
pub(crate) struct CompiledRules {
    subject: Option<String>,
    env: Option<Arc<Env>>,
    rules: Vec<Condition>,
}

struct Condition {
    name: String,
    /// For a refusal that is only found once the schema is parsed.
    #[cfg_attr(not(any(feature = "avro", feature = "protobuf")), allow(dead_code))]
    summary: String,
    guard: Option<Expression>,
    body: Expression,
    /// `None` lets the record through (`NONE`).
    on_failure: Option<String>,
    /// Every field name the expression reads, and every string literal: what
    /// `message.a` and `message['a']` have in common.
    #[cfg_attr(not(any(feature = "avro", feature = "protobuf")), allow(dead_code))]
    names: BTreeSet<String>,
}

impl CompiledRules {
    /// Compile `rules`, or refuse them all with a reason for each bad one.
    pub(crate) async fn compile(
        rules: &[&Rule],
        subject: Option<&str>,
        direction: Direction,
        records: Records,
    ) -> Result<Self> {
        let sources: Vec<Rule> = rules.iter().map(|&r| r.clone()).collect();
        let (tx, rx) = tokio::sync::oneshot::channel();
        std::thread::Builder::new()
            .name("schemreg-cel".into())
            .stack_size(COMPILE_STACK_BYTES)
            .spawn(move || {
                // Fails only if the caller stopped waiting.
                let _ = tx.send(compile_all(&sources, direction, records));
            })
            .map_err(|e| {
                SchemaRegError::invalid_state(format!("cannot start the CEL compiler thread: {e}"))
            })?;
        let compiled = rx
            .await
            // The parser panicked on this expression.
            .unwrap_or_else(|_| Err("the CEL compiler failed".into()));
        match compiled {
            Ok((env, rules)) => Ok(Self {
                subject: subject.map(str::to_owned),
                env: Some(Arc::new(env)),
                rules,
            }),
            Err(reasons) => Err(SchemaRegError::rule_refused(subject, reasons)),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }

    /// Refuse the rules that read one of `fields`, whose types CEL has no value
    /// for here, or every rule if that is the type of the whole `record`.
    #[cfg(any(feature = "avro", feature = "protobuf"))]
    fn refuse_reading(&self, fields: &BTreeSet<String>, record: bool) -> Result<()> {
        let refused: Vec<_> = self
            .rules
            .iter()
            .filter(|r| record || !r.names.is_disjoint(fields))
            .map(|r| {
                format!(
                    "{}: it reads a decimal, a timestamp or another type conditions cannot use",
                    r.summary
                )
            })
            .collect();
        if refused.is_empty() {
            return Ok(());
        }
        Err(SchemaRegError::rule_refused(
            self.subject.as_deref(),
            refused.join("; "),
        ))
    }

    /// Run every rule on one record.
    fn check<'v>(&self, message: impl FnOnce() -> Box<dyn Val + 'v>) -> Result<()> {
        let Some(env) = &self.env else { return Ok(()) };
        let mut context = Context::with_env(Arc::clone(env));
        context.add_variable_as_val(MESSAGE, message());
        for rule in &self.rules {
            let Err(reason) = rule.run(&context) else {
                continue;
            };
            match &rule.on_failure {
                Some(action) => {
                    return Err(SchemaRegError::RuleViolated {
                        subject: self.subject.clone(),
                        rule: rule.name.clone(),
                        action: action.clone(),
                        reason,
                    });
                }
                None => tracing::debug!(
                    rule = %rule.name.escape_debug(),
                    reason,
                    "data-contract rule violated; its onFailure is NONE"
                ),
            }
        }
        Ok(())
    }
}

impl Condition {
    fn run(&self, context: &Context<'_, '_>) -> std::result::Result<(), &'static str> {
        if let Some(guard) = &self.guard {
            match Value::resolve(guard, context) {
                Ok(Value::Bool(true)) => {}
                // As in Confluent's clients, a guard on an absent field does
                // not select the record. Any other failure is not an answer.
                Ok(Value::Bool(false)) | Err(ExecutionError::NoSuchKey(_)) => return Ok(()),
                Ok(_) => return Err("the guard is not a boolean"),
                Err(e) => return Err(describe(&e)),
            }
        }
        match Value::resolve(&self.body, context) {
            Ok(Value::Bool(true)) => Ok(()),
            Ok(Value::Bool(false)) => Err(FALSE),
            Ok(_) => Err("the condition is not a boolean"),
            Err(e) => Err(describe(&e)),
        }
    }
}

/// A fixed text per kind of failure: the error itself quotes record values.
fn describe(error: &ExecutionError) -> &'static str {
    match error {
        ExecutionError::NoSuchKey(_) => "it reads a field or key the record does not have",
        ExecutionError::NoSuchOverload(_)
        | ExecutionError::UnexpectedType { .. }
        | ExecutionError::UnsupportedBinaryOperator(..)
        | ExecutionError::ValuesNotComparable(..) => {
            "it applies an operation to a value of the wrong type"
        }
        ExecutionError::IndexOutOfBounds(_) => "it reads past the end of a list",
        ExecutionError::DivisionByZero(_) | ExecutionError::RemainderByZero(_) => {
            "it divides by zero"
        }
        ExecutionError::Overflow(..) => "its arithmetic overflows",
        ExecutionError::IterationBudgetExceeded { .. } => "it takes too many steps on this record",
        _ => "it cannot be evaluated",
    }
}

// ── Compiling ─────────────────────────────────────────────────────────────

type Compiled = std::result::Result<(Env, Vec<Condition>), String>;

fn compile_all(rules: &[Rule], direction: Direction, records: Records) -> Compiled {
    let total: usize = rules
        .iter()
        .filter_map(|r| r.expr.as_ref())
        .map(String::len)
        .sum();
    if total > MAX_EXPR_BYTES {
        return Err(format!("the expressions exceed {MAX_EXPR_BYTES} bytes"));
    }
    let mut env = Env::stdlib();
    env.set_options(RuntimeOptions::default().with_max_iterations(MAX_ITERATIONS));
    #[cfg(feature = "protobuf")]
    protobuf::declare(&mut env)?;
    let mut compiled = Vec::with_capacity(rules.len());
    let mut refused = Vec::new();
    for rule in rules {
        match compile(&mut env, rule, direction, records) {
            Ok(condition) => compiled.push(condition),
            Err(reason) => refused.push(format!("{}: {reason}", rule.summary())),
        }
    }
    if refused.is_empty() {
        Ok((env, compiled))
    } else {
        Err(refused.join("; "))
    }
}

fn compile(
    env: &mut Env,
    rule: &Rule,
    direction: Direction,
    records: Records,
) -> std::result::Result<Condition, String> {
    let on_success = action(rule.on_success.as_deref(), &rule.mode, direction, "NONE");
    if on_success != "NONE" {
        return Err("its onSuccess action is not NONE".into());
    }
    let on_failure = match action(rule.on_failure.as_deref(), &rule.mode, direction, "ERROR") {
        "NONE" => None,
        known @ ("ERROR" | "DLQ") => Some(known.to_owned()),
        _ => return Err("its onFailure action is not ERROR, DLQ or NONE".into()),
    };

    let expr = rule.expr.as_deref().unwrap_or_default();
    let whole = rule
        .params
        .get(IGNORE_GUARD_SEPARATOR)
        .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    let (guard, body) = match expr.split_once(';') {
        Some((guard, body)) if !whole => (Some(guard).filter(|g| !g.trim().is_empty()), body),
        _ => (None, expr),
    };
    if body.trim().is_empty() {
        return Err("it has no expression".into());
    }

    let mut names = BTreeSet::new();
    let mut parse = |source: &str| -> std::result::Result<Expression, String> {
        let mut parsed = env
            .parser()
            .max_recursion_depth(MAX_EXPR_DEPTH)
            .parse(source)
            .map_err(|_| {
                format!(
                    "its expression is not valid CEL, or nests deeper than {MAX_EXPR_DEPTH} \
                     levels{}",
                    if guard.is_some() {
                        " (a ';' separates guard and condition; set the parameter \
                         cel.ignore.guard.separator to keep one)"
                    } else {
                        ""
                    }
                )
            })?;
        check_names(&parsed, env)?;
        prepare(&mut parsed, env, records, &mut names)?;
        Ok(parsed)
    };
    Ok(Condition {
        name: rule.name.clone(),
        summary: rule.summary(),
        guard: guard.map(&mut parse).transpose()?,
        body: parse(body)?,
        on_failure,
        names,
    })
}

/// The action for `direction`: a `WRITEREAD` rule may name two, `write,read`.
fn action<'a>(
    configured: Option<&'a str>,
    mode: &RuleMode,
    direction: Direction,
    default: &'a str,
) -> &'a str {
    let configured = configured.filter(|a| !a.is_empty()).unwrap_or(default);
    match configured.split_once(',') {
        Some((write, read)) if *mode == RuleMode::WriteRead => match direction {
            Direction::Write => write,
            Direction::Read => read,
        },
        _ => configured,
    }
}

/// Refuse names that can never resolve. Left to run time, a typo in a
/// guard would look like a guard that failed.
fn check_names(expr: &Expression, env: &Env) -> std::result::Result<(), String> {
    let references = expr.references();
    let variables = references.variables().into_iter();
    if let Some(name) = variables
        .chain(references.functions())
        .find(|n| TIME_NAMES.contains(n))
    {
        return Err(format!("it uses '{name}', and times are not supported"));
    }
    for name in references.variables() {
        if name != MESSAGE && !TYPE_NAMES.contains(&name) {
            return Err(format!(
                "it uses the unknown variable '{}'",
                name.escape_debug()
            ));
        }
    }
    for name in references.functions() {
        // Operators are spelled `_+_`, `!_`, `@in`.
        let named = name.starts_with(|c: char| c.is_ascii_alphabetic());
        if named && env.function(name).is_none() {
            return Err(format!(
                "it calls the unknown function '{}'",
                name.escape_debug()
            ));
        }
    }
    Ok(())
}

/// Collect the names in `expr`, compile its literal regular expressions once,
/// and give `has()` Protobuf's meaning on Protobuf records.
fn prepare(
    node: &mut Expression,
    env: &mut Env,
    records: Records,
    names: &mut BTreeSet<String>,
) -> std::result::Result<(), String> {
    match &mut node.expr {
        Expr::Unspecified | Expr::Ident(_) => {}
        Expr::Literal(LiteralValue::String(s)) => {
            names.insert(s.inner().to_owned());
        }
        Expr::Literal(_) => {}
        Expr::Select(select) => {
            prepare(&mut select.operand, env, records, names)?;
            if !select.test {
                names.insert(select.field.clone());
            } else if records == Records::Protobuf {
                let operand = std::mem::take(&mut *select.operand);
                let field = Expression {
                    id: node.id,
                    expr: Expr::Literal(LiteralValue::String(
                        std::mem::take(&mut select.field).into(),
                    )),
                };
                node.expr = call(HAS, vec![operand, field]);
            }
        }
        Expr::Call(function) => {
            for part in function
                .target
                .as_deref_mut()
                .into_iter()
                .chain(&mut function.args)
            {
                prepare(part, env, records, names)?;
            }
            if function.func_name == "matches"
                && let Some(Expr::Literal(LiteralValue::String(pattern))) =
                    function.args.last().map(|a| &a.expr)
                && function.args.len() + usize::from(function.target.is_some()) == 2
            {
                let name = declare_regex(env, pattern.inner())?;
                function.args.pop();
                let subject = match function.target.take() {
                    Some(target) => *target,
                    None => std::mem::take(&mut function.args[0]),
                };
                node.expr = call(&name, vec![subject]);
            }
        }
        Expr::Comprehension(c) => {
            for part in [
                &mut c.iter_range,
                &mut c.accu_init,
                &mut c.loop_cond,
                &mut c.loop_step,
                &mut c.result,
            ] {
                prepare(part, env, records, names)?;
            }
        }
        Expr::List(list) => {
            for element in &mut list.elements {
                prepare(element, env, records, names)?;
            }
        }
        Expr::Map(map) => {
            for entry in &mut map.entries {
                if let EntryExpr::MapEntry(entry) = &mut entry.expr {
                    prepare(&mut entry.key, env, records, names)?;
                    prepare(&mut entry.value, env, records, names)?;
                }
            }
        }
        Expr::Struct(_) => return Err("it builds a message, which this crate cannot".into()),
    }
    Ok(())
}

/// `has()` on a Protobuf record. Not an identifier, so no expression can call it.
const HAS: &str = "@schemreg.has";

fn call(function: &str, args: Vec<Expression>) -> Expr {
    Expr::Call(CallExpr {
        func_name: function.to_owned(),
        target: None,
        args,
    })
}

/// Declare a function that matches `pattern`, and return its name.
fn declare_regex(env: &mut Env, pattern: &str) -> std::result::Result<String, String> {
    let regex = regex::RegexBuilder::new(pattern)
        .size_limit(MAX_REGEX_BYTES)
        .build()
        .map_err(|_| {
            "a regular expression in it is invalid or too large (look-around and \
             back-references are not supported)"
                .to_owned()
        })?;
    // One declaration per distinct pattern.
    let name = format!("@schemreg.matches:{pattern}");
    if env.function(&name).is_none() {
        env.add_overload_with(&name, &name, vec![STRING_TYPE], move |args| {
            let text = args
                .first()
                .and_then(|a| a.downcast_ref::<cel::common::types::CelString<'_>>())
                .ok_or(ExecutionError::MissingArgumentOrTarget)?;
            Ok(CowVal::owned(CelBool::from(regex.is_match(text.inner()))))
        })
        .map_err(|_| "a regular expression in it cannot be declared".to_owned())?;
    }
    Ok(name)
}

/// A value CEL has no type for. Every operator but `==` fails on it.
#[cfg(any(feature = "avro", feature = "json", feature = "protobuf"))]
#[derive(Debug, Clone, Copy)]
struct Unsupported;

#[cfg(any(feature = "avro", feature = "json", feature = "protobuf"))]
static UNSUPPORTED: cel::common::types::Type =
    cel::common::types::Type::new_unspecified_type("unsupported");

#[cfg(any(feature = "avro", feature = "json", feature = "protobuf"))]
impl Val for Unsupported {
    fn get_type(&self) -> &cel::common::types::Type {
        &UNSUPPORTED
    }

    fn cel_type() -> &'static cel::common::types::Type {
        &UNSUPPORTED
    }

    fn clone_as_boxed<'v>(&self) -> Box<dyn Val + 'v> {
        Box::new(*self)
    }
}

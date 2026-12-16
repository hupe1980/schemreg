//! Data contracts: the `metadata` and `ruleSet` a Confluent registry attaches
//! to a schema, and the rule policy every codec applies.
//!
//! A data contract adds two things to a schema version. **Metadata** — tags,
//! properties such as `application.major.version`, and the names of sensitive
//! fields — is read and selected on, never enforced. **Rules** are executable:
//! a CEL condition that must hold for every record, a field-level encryption
//! transform, a JSONata migration between major versions.
//!
//! `schemreg` does not execute rules. It does the one safe thing a client that
//! cannot execute them can do: **it refuses to write or read through a schema
//! whose rules would apply** and says which rules those are, with
//! [`SchemaRegError::RuleRefused`]. A
//! producer that skipped an encryption rule would write plaintext where every
//! other client writes ciphertext; failing closed is the only answer that
//! cannot leak. [`RulePolicy::Ignore`] opts out, explicitly, per codec.
//!
//! Migration rules apply only when a consumer reads across major versions,
//! which no codec here does, so they never refuse anything. Disabled rules are
//! skipped, as Confluent's clients skip them.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use crate::error::{Result, SchemaRegError};
use crate::types::Schema;

/// Upper bound on rules per rule set, against a hostile registry response.
#[cfg_attr(not(feature = "confluent"), allow(dead_code))]
pub(crate) const MAX_RULES: usize = 256;

/// Upper bound on one rule parameter value, against a hostile registry response.
#[cfg_attr(not(feature = "confluent"), allow(dead_code))]
pub(crate) const MAX_RULE_PARAM_BYTES: usize = 64 * 1024;

/// A schema version's contract metadata.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ContractMetadata {
    /// Tags per field path, e.g. `"Order.ssn" → ["PII"]`.
    pub tags: BTreeMap<String, Vec<String>>,
    /// Free-form properties, e.g. `"application.major.version" → "2"`.
    pub properties: BTreeMap<String, String>,
    /// Property names whose values are sensitive.
    pub sensitive: Vec<String>,
}

impl ContractMetadata {
    /// Metadata with these properties and nothing else.
    #[must_use]
    pub fn with_properties<K, V>(properties: impl IntoIterator<Item = (K, V)>) -> Self
    where
        K: Into<String>,
        V: Into<String>,
    {
        Self {
            properties: properties
                .into_iter()
                .map(|(k, v)| (k.into(), v.into()))
                .collect(),
            ..Self::default()
        }
    }
}

/// A schema version's rules.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct RuleSet {
    /// Rules on every record written or read with the schema.
    pub domain_rules: Vec<Rule>,
    /// Rules between major versions; never applied by this crate.
    pub migration_rules: Vec<Rule>,
}

impl RuleSet {
    /// A rule set of these domain rules.
    #[must_use]
    pub fn domain(rules: impl IntoIterator<Item = Rule>) -> Self {
        Self {
            domain_rules: rules.into_iter().collect(),
            migration_rules: Vec::new(),
        }
    }

    /// The enabled domain rules that apply in `direction`.
    pub fn applicable(&self, direction: Direction) -> impl Iterator<Item = &Rule> {
        self.domain_rules
            .iter()
            .filter(move |r| !r.disabled && r.mode.applies_to(direction))
    }
}

/// One data-contract rule.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Rule {
    /// Unique within the rule set.
    pub name: String,
    /// Free-form description.
    pub doc: Option<String>,
    /// Condition or transform.
    pub kind: RuleKind,
    /// When the rule runs.
    pub mode: RuleMode,
    /// The executor, e.g. `CEL`, `CEL_FIELD`, `ENCRYPT`, `JSONATA`.
    pub rule_type: String,
    /// Field tags the rule targets.
    pub tags: Vec<String>,
    /// Executor parameters.
    pub params: BTreeMap<String, String>,
    /// The rule body, e.g. a CEL expression.
    pub expr: Option<String>,
    /// Action on success, e.g. `NONE`.
    pub on_success: Option<String>,
    /// Action on failure, e.g. `ERROR` (Confluent's default) or `DLQ`.
    pub on_failure: Option<String>,
    /// A disabled rule is skipped.
    pub disabled: bool,
    /// Fields this crate does not model, as the registry sent them (raw JSON
    /// object text), so a round trip loses nothing.
    pub extra: Option<Arc<str>>,
}

impl Rule {
    /// A rule with no expression, parameters or tags.
    #[must_use]
    pub fn new(
        name: impl Into<String>,
        kind: RuleKind,
        mode: RuleMode,
        rule_type: impl Into<String>,
    ) -> Self {
        Self {
            name: name.into(),
            doc: None,
            kind,
            mode,
            rule_type: rule_type.into(),
            tags: Vec::new(),
            params: BTreeMap::new(),
            expr: None,
            on_success: None,
            on_failure: None,
            disabled: false,
            extra: None,
        }
    }

    /// Set the rule body.
    #[must_use]
    pub fn expr(mut self, expr: impl Into<String>) -> Self {
        self.expr = Some(expr.into());
        self
    }
}

/// A rule's kind.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum RuleKind {
    /// Must hold, or the record is rejected (`CONDITION`).
    Condition,
    /// Rewrites the record or a field (`TRANSFORM`).
    Transform,
    /// A kind this crate does not know.
    Other(String),
}

/// When a rule runs.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum RuleMode {
    /// On write (`WRITE`).
    Write,
    /// On read (`READ`).
    Read,
    /// On both (`WRITEREAD`).
    WriteRead,
    /// Migration to a newer major version (`UPGRADE`).
    Upgrade,
    /// Migration to an older major version (`DOWNGRADE`).
    Downgrade,
    /// Both migrations (`UPDOWN`).
    UpDown,
    /// A mode this crate does not know; treated as applying in both
    /// directions, so an unknown rule fails closed.
    Other(String),
}

impl RuleMode {
    /// Whether a domain rule in this mode runs in `direction`.
    #[must_use]
    pub fn applies_to(&self, direction: Direction) -> bool {
        match self {
            Self::WriteRead | Self::Other(_) => true,
            Self::Write => direction == Direction::Write,
            Self::Read => direction == Direction::Read,
            Self::Upgrade | Self::Downgrade | Self::UpDown => false,
        }
    }

    /// The registry's spelling.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Write => "WRITE",
            Self::Read => "READ",
            Self::WriteRead => "WRITEREAD",
            Self::Upgrade => "UPGRADE",
            Self::Downgrade => "DOWNGRADE",
            Self::UpDown => "UPDOWN",
            Self::Other(s) => s,
        }
    }
}

impl From<&str> for RuleMode {
    fn from(s: &str) -> Self {
        match s {
            "WRITE" => Self::Write,
            "READ" => Self::Read,
            "WRITEREAD" => Self::WriteRead,
            "UPGRADE" => Self::Upgrade,
            "DOWNGRADE" => Self::Downgrade,
            "UPDOWN" => Self::UpDown,
            other => Self::Other(other.to_owned()),
        }
    }
}

impl RuleKind {
    /// The registry's spelling.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Condition => "CONDITION",
            Self::Transform => "TRANSFORM",
            Self::Other(s) => s,
        }
    }
}

impl From<&str> for RuleKind {
    fn from(s: &str) -> Self {
        match s {
            "CONDITION" => Self::Condition,
            "TRANSFORM" => Self::Transform,
            other => Self::Other(other.to_owned()),
        }
    }
}

/// Which way a record flows through a codec.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Direction {
    /// Encoding: a producer.
    Write,
    /// Decoding: a consumer.
    Read,
}

/// What a codec does with a schema whose rules would apply.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum RulePolicy {
    /// Fail with [`RuleRefused`](crate::SchemaRegError::RuleRefused).
    /// **Default.**
    #[default]
    Refuse,
    /// Proceed without the rules, logging a warning once per schema. Only for
    /// rules you know to be enforced elsewhere — a skipped encryption rule
    /// writes plaintext.
    Ignore,
}

impl RulePolicy {
    /// Apply the policy to `schema`, the writer schema of `subject` (if known).
    #[cfg_attr(
        not(any(
            feature = "confluent",
            feature = "avro",
            feature = "json",
            feature = "protobuf"
        )),
        allow(dead_code)
    )]
    pub(crate) fn check(
        self,
        schema: &Schema,
        subject: Option<&str>,
        direction: Direction,
    ) -> Result<()> {
        let Some(rules) = schema.rule_set.as_deref() else {
            return Ok(());
        };
        let applicable: Vec<&Rule> = rules.applicable(direction).collect();
        if applicable.is_empty() {
            return Ok(());
        }
        let summary = RuleSummary(&applicable).to_string();
        match self {
            Self::Refuse => Err(SchemaRegError::rule_refused(
                subject.or(schema.subject.as_deref()),
                summary,
            )),
            Self::Ignore => {
                tracing::warn!(
                    rules = %summary,
                    ?direction,
                    "data-contract rules ignored by RulePolicy::Ignore"
                );
                Ok(())
            }
        }
    }
}

#[cfg_attr(
    not(any(
        feature = "confluent",
        feature = "avro",
        feature = "json",
        feature = "protobuf"
    )),
    allow(dead_code)
)]
struct RuleSummary<'a>(&'a [&'a Rule]);

impl fmt::Display for RuleSummary<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, r) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str(", ")?;
            }
            // Registry-controlled text: escaped, so a name cannot forge a line.
            write!(
                f,
                "{} ({} {} {})",
                r.name.escape_debug(),
                r.rule_type.escape_debug(),
                r.kind.as_str().escape_debug(),
                r.mode.as_str().escape_debug()
            )?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::types::{SchemaId, SchemaType};

    fn schema(rules: RuleSet) -> Schema {
        Schema::new(SchemaId::new(1), SchemaType::Avro, "\"string\"").with_rule_set(rules)
    }

    #[test]
    fn write_rules_refuse_encoding_but_not_decoding() {
        let s = schema(RuleSet::domain([Rule::new(
            "checkSsn",
            RuleKind::Condition,
            RuleMode::Write,
            "CEL",
        )]));
        let err = RulePolicy::Refuse
            .check(&s, None, Direction::Write)
            .unwrap_err();
        assert!(err.is_rule_refused() && !err.is_retryable(), "{err}");
        assert!(
            err.to_string().contains("checkSsn (CEL CONDITION WRITE)"),
            "{err}"
        );
        assert!(RulePolicy::Refuse.check(&s, None, Direction::Read).is_ok());
        assert!(RulePolicy::Ignore.check(&s, None, Direction::Write).is_ok());
    }

    #[test]
    fn unknown_modes_fail_closed_and_disabled_or_migration_rules_do_not() {
        let mut disabled = Rule::new("off", RuleKind::Transform, RuleMode::WriteRead, "ENCRYPT");
        disabled.disabled = true;
        let mut set = RuleSet::domain([disabled]);
        set.migration_rules.push(Rule::new(
            "up",
            RuleKind::Transform,
            RuleMode::Upgrade,
            "JSONATA",
        ));
        assert!(
            RulePolicy::Refuse
                .check(&schema(set), None, Direction::Write)
                .is_ok()
        );

        let odd = RuleSet::domain([Rule::new(
            "x",
            RuleKind::Other("NEW".into()),
            RuleMode::from("SOMETIMES"),
            "X",
        )]);
        assert!(
            RulePolicy::Refuse
                .check(&schema(odd.clone()), None, Direction::Read)
                .is_err()
        );
        assert!(
            RulePolicy::Refuse
                .check(&schema(odd), None, Direction::Write)
                .is_err()
        );
    }

    #[test]
    fn refusals_omit_rule_bodies_and_escape_names() {
        let mut rule = Rule::new(
            "evil\nname",
            RuleKind::Transform,
            RuleMode::Write,
            "ENC\u{1b}[31m",
        )
        .expr("secret-marker-expr");
        rule.params
            .insert("key".into(), "secret-marker-param".into());
        let err = RulePolicy::Refuse
            .check(
                &schema(RuleSet::domain([rule.clone()])),
                None,
                Direction::Write,
            )
            .unwrap_err();
        let text = format!("{err} {err:?}");
        assert!(!text.contains("secret-marker"), "{text}");
        assert!(!text.contains('\n') && !text.contains('\u{1b}'), "{text}");
        assert!(err.to_string().contains("evil\\nname"), "{err}");

        // The opt-out warning uses the same summary.
        #[derive(Clone, Default)]
        struct Buf(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for Buf {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let out = Buf::default();
        let writer = out.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            RulePolicy::Ignore.check(&schema(RuleSet::domain([rule])), None, Direction::Write)
        })
        .unwrap();
        let logged = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
        assert!(logged.contains("evil\\nname"), "{logged}");
        assert!(!logged.contains("secret-marker"), "{logged}");
        assert_eq!(logged.lines().count(), 1, "{logged}");
    }
}

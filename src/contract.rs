//! Data contracts: the `metadata` and `ruleSet` a Confluent registry attaches
//! to a schema, and the rule policy every codec applies.
//!
//! A data contract adds two things to a schema version. **Metadata** — tags,
//! properties such as `application.major.version`, and the names of sensitive
//! fields — is read and selected on, never enforced. **Rules** are executable:
//! a CEL condition that must hold for every record, a field-level encryption
//! transform, a JSONata migration between major versions.
//!
//! # What runs
//!
//! With the `cel` feature, the Avro, JSON and Protobuf codecs run **CEL
//! conditions** (type `CEL`, kind `CONDITION`): a record that breaks one fails
//! with [`SchemaRegError::RuleViolated`]. Every other rule that would apply —
//! field transforms, encryption, JSONata, whole-payload encoding rules, or any
//! rule at all without the feature — makes the codec **refuse the schema**
//! with [`SchemaRegError::RuleRefused`], naming the rule and the reason. A
//! producer that skipped an encryption rule would write plaintext where every
//! other client writes ciphertext; failing closed is the only answer that
//! cannot leak. [`RulePolicy::Ignore`] opts out, explicitly, per codec.
//!
//! [`ConfluentSchemaEncoder`](https://docs.rs/schemreg/latest/schemreg/struct.ConfluentSchemaEncoder.html)
//! and [`WireFormatDecoder`](crate::WireFormatDecoder) handle bytes they cannot
//! read, so they refuse conditions too.
//!
//! # How a condition runs
//!
//! As in Confluent's clients, `message` is the record; `guard;body` runs the body
//! only for records the guard selects; and `onFailure` decides what a failure does: `ERROR` and `DLQ` fail the call
//! (sending the record to a dead-letter topic is up to you — the error names
//! the action), `NONE` lets the record through. A condition that cannot be
//! evaluated has failed. A null record is not checked.
//!
//! Conditions see the record **as it is on the wire**: Avro values carry the
//! writer schema's types, and a Protobuf field has its presence and default.
//! Before the first record, the codec refuses a rule that could never run: one
//! that names an unknown variable or function, has an invalid regular
//! expression, or reads a decimal, a timestamp or a duration. Times — `now`,
//! `timestamp()`, `duration()` — are not supported: the CEL library's only
//! backend for them is unmaintained.
//!
//! # What never applies
//!
//! Migration rules apply only when a consumer reads across major versions,
//! which no codec here does. Disabled rules, and rule sets whose `enableAt` is
//! `GATEWAY` or `NONE`, are skipped, as Confluent's clients skip them.

use std::collections::BTreeMap;
use std::ptr;
use std::sync::Arc;

use crate::error::{Result, SchemaRegError};
use crate::rules::CompiledRules;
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
    /// Rules on the serialised payload, e.g. encrypting all of it.
    pub encoding_rules: Vec<Rule>,
    /// Where the rules run: `ALL` (the default), `CLIENT`, `GATEWAY` or `NONE`.
    pub enable_at: Option<String>,
}

impl RuleSet {
    /// A rule set of these domain rules.
    #[must_use]
    pub fn domain(rules: impl IntoIterator<Item = Rule>) -> Self {
        Self {
            domain_rules: rules.into_iter().collect(),
            ..Self::default()
        }
    }

    /// The domain and encoding rules a client runs in `direction`: enabled, of
    /// a matching mode, in a rule set not reserved for a gateway.
    pub fn applicable(&self, direction: Direction) -> impl Iterator<Item = &Rule> {
        // An unknown environment applies, so it fails closed.
        let here = !matches!(self.enable_at.as_deref(), Some("GATEWAY" | "NONE"));
        self.domain_rules
            .iter()
            .chain(&self.encoding_rules)
            .filter(move |r| here && !r.disabled && r.mode.applies_to(direction))
    }

    #[cfg(feature = "confluent")]
    pub(crate) fn is_empty(&self) -> bool {
        self.domain_rules.is_empty()
            && self.migration_rules.is_empty()
            && self.encoding_rules.is_empty()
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
    /// Whether a domain or encoding rule in this mode runs in `direction`.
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
    /// Run the rules this build can run — CEL conditions, with the `cel`
    /// feature — and fail with
    /// [`RuleRefused`](crate::SchemaRegError::RuleRefused) if any other rule
    /// would apply. **Default.**
    #[default]
    Enforce,
    /// Proceed without any rule, logging a warning once per schema. Only for
    /// rules you know to be enforced elsewhere — a skipped encryption rule
    /// writes plaintext.
    Ignore,
}

/// What a codec can show a rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)] // Each codec feature uses its own.
pub(crate) enum Records {
    /// Bytes the codec does not read.
    Opaque,
    /// A Protobuf record of a type the decoder was not told.
    UntypedProtobuf,
    /// Avro or JSON values.
    Values,
    /// Protobuf messages, where a field has presence and a default.
    Protobuf,
}

impl RulePolicy {
    /// Apply the policy to `schema`, the writer schema of `subject` (if known),
    /// returning the rules to run on every record.
    pub(crate) async fn prepare(
        self,
        schema: &Schema,
        subject: Option<&str>,
        direction: Direction,
        records: Records,
    ) -> Result<CompiledRules> {
        let set = schema.rule_set.as_deref();
        let mut rules: Vec<&Rule> = set
            .into_iter()
            .flat_map(|set| set.applicable(direction))
            .collect();
        if rules.is_empty() {
            return Ok(CompiledRules::default());
        }
        if direction == Direction::Read {
            // Confluent's clients undo on read, last rule first.
            rules.reverse();
        }
        if self == Self::Ignore {
            let summary = rules.iter().map(|r| r.summary()).collect::<Vec<_>>();
            tracing::warn!(
                rules = %summary.join(", "),
                ?direction,
                "data-contract rules ignored by RulePolicy::Ignore"
            );
            return Ok(CompiledRules::default());
        }
        let subject = subject.or(schema.subject.as_deref());
        let refused: Vec<String> = rules
            .iter()
            .filter_map(|r| {
                let encoding = set.is_some_and(|s| s.encoding_rules.iter().any(|e| ptr::eq(e, *r)));
                let reason = if encoding {
                    "this crate runs no encoding rules"
                } else {
                    r.refusal(records)?
                };
                Some(format!("{}: {reason}", r.summary()))
            })
            .collect();
        if !refused.is_empty() {
            return Err(SchemaRegError::rule_refused(subject, refused.join("; ")));
        }
        CompiledRules::compile(&rules, subject, direction, records).await
    }
}

impl Rule {
    /// Name, type, kind and mode. Registry-controlled text: escaped, so a name
    /// cannot forge a log line. Never the expression or a parameter.
    pub(crate) fn summary(&self) -> String {
        format!(
            "{} ({} {} {})",
            self.name.escape_debug(),
            self.rule_type.escape_debug(),
            self.kind.as_str().escape_debug(),
            self.mode.as_str().escape_debug()
        )
    }

    /// Why this rule cannot run on `records`, before looking at its body.
    fn refusal(&self, records: Records) -> Option<&'static str> {
        if self.rule_type != "CEL" || self.kind != RuleKind::Condition {
            return Some("this crate runs only CEL conditions");
        }
        if !matches!(
            self.mode,
            RuleMode::Write | RuleMode::Read | RuleMode::WriteRead
        ) {
            return Some("unknown mode");
        }
        match records {
            Records::Opaque => Some("this codec does not read the record; use a typed codec"),
            Records::UntypedProtobuf => {
                Some("the message type is unknown; set expected_descriptor on the decoder")
            }
            Records::Values | Records::Protobuf if cfg!(feature = "cel") => None,
            Records::Values | Records::Protobuf => {
                Some("enable schemreg's `cel` feature to run CEL conditions")
            }
        }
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

    async fn prepare(policy: RulePolicy, rules: RuleSet, direction: Direction) -> Result<()> {
        policy
            .prepare(&schema(rules), None, direction, Records::Opaque)
            .await
            .map(|rules| assert!(rules.is_empty()))
    }

    #[tokio::test]
    async fn write_rules_refuse_encoding_but_not_decoding() {
        let set = RuleSet::domain([Rule::new(
            "checkSsn",
            RuleKind::Condition,
            RuleMode::Write,
            "CEL",
        )]);
        let err = prepare(RulePolicy::Enforce, set.clone(), Direction::Write)
            .await
            .unwrap_err();
        assert!(err.is_rule_refused() && !err.is_retryable(), "{err}");
        assert!(
            err.to_string().contains("checkSsn (CEL CONDITION WRITE)"),
            "{err}"
        );
        for (policy, direction) in [
            (RulePolicy::Enforce, Direction::Read),
            (RulePolicy::Ignore, Direction::Write),
        ] {
            prepare(policy, set.clone(), direction).await.unwrap();
        }
    }

    #[tokio::test]
    async fn unknown_modes_fail_closed_and_disabled_or_migration_rules_do_not() {
        let mut disabled = Rule::new("off", RuleKind::Transform, RuleMode::WriteRead, "ENCRYPT");
        disabled.disabled = true;
        let mut set = RuleSet::domain([disabled]);
        set.migration_rules.push(Rule::new(
            "up",
            RuleKind::Transform,
            RuleMode::Upgrade,
            "JSONATA",
        ));
        prepare(RulePolicy::Enforce, set, Direction::Write)
            .await
            .unwrap();

        let odd = RuleSet::domain([Rule::new(
            "x",
            RuleKind::Other("NEW".into()),
            RuleMode::from("SOMETIMES"),
            "X",
        )]);
        for direction in [Direction::Read, Direction::Write] {
            prepare(RulePolicy::Enforce, odd.clone(), direction)
                .await
                .unwrap_err();
        }
    }

    #[tokio::test]
    async fn encoding_rules_are_refused_and_enable_at_is_honoured() {
        // Even a condition: it would run on the payload, not on the record.
        let mut set = RuleSet::default();
        set.encoding_rules
            .push(Rule::new("whole", RuleKind::Condition, RuleMode::WriteRead, "CEL").expr("true"));
        for (enable_at, refused) in [
            (None, true),
            (Some("ALL"), true),
            (Some("CLIENT"), true),
            (Some("SOMEWHERE_NEW"), true),
            (Some("GATEWAY"), false),
            (Some("NONE"), false),
        ] {
            set.enable_at = enable_at.map(str::to_owned);
            let got = RulePolicy::Enforce
                .prepare(
                    &schema(set.clone()),
                    None,
                    Direction::Write,
                    Records::Values,
                )
                .await;
            assert_eq!(got.is_err(), refused, "{enable_at:?}");
        }
    }

    #[tokio::test]
    async fn refusals_omit_rule_bodies_and_escape_names() {
        let mut rule = Rule::new(
            "evil\nname",
            RuleKind::Transform,
            RuleMode::Write,
            "ENC\u{1b}[31m",
        )
        .expr("secret-marker-expr");
        rule.params
            .insert("key".into(), "secret-marker-param".into());
        let err = prepare(
            RulePolicy::Enforce,
            RuleSet::domain([rule.clone()]),
            Direction::Write,
        )
        .await
        .unwrap_err();
        let text = format!("{err} {err:?}");
        assert!(!text.contains("secret-marker"), "{text}");
        assert!(!text.contains('\n') && !text.contains('\u{1b}'), "{text}");
        assert!(err.to_string().contains("evil\\nname"), "{err}");

        // The opt-out warning logs this same summary as its `rules` field.
        // Asserted directly: capturing the log races other tests' callsites.
        let summary = rule.summary();
        assert!(summary.contains("evil\\nname"), "{summary}");
        assert!(!summary.contains("secret-marker"), "{summary}");
        assert!(
            !summary.contains('\n') && !summary.contains('\u{1b}'),
            "{summary}"
        );
    }
}

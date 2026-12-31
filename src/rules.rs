//! Running CEL conditions on records.
//!
//! An expression comes from the registry, so it is untrusted: its length,
//! nesting, regular expressions and iterations are all bounded, and
//! it is compiled on a thread of its own, because the parser needs far more
//! stack per level than an async worker has. Nothing derived from an
//! expression or a record reaches an error or a log line, except the names of
//! variables and functions a refused expression uses.
//!
//! Without the `cel` feature, [`CompiledRules`] is always empty.

#[cfg(feature = "cel")]
pub(crate) use engine::CompiledRules;
#[cfg(not(feature = "cel"))]
pub(crate) use off::CompiledRules;

#[cfg(not(feature = "cel"))]
#[allow(dead_code)] // Each codec feature uses its own.
mod off {
    use crate::contract::{Direction, Records, Rule};
    use crate::error::{Result, SchemaRegError};

    #[derive(Default)]
    pub(crate) struct CompiledRules(());

    impl CompiledRules {
        /// Unreachable: the policy refuses every rule before this.
        pub(crate) async fn compile(
            rules: &[&Rule],
            subject: Option<&str>,
            _: Direction,
            _: Records,
        ) -> Result<Self> {
            let summary: Vec<_> = rules.iter().map(|r| r.summary()).collect();
            Err(SchemaRegError::rule_refused(subject, summary.join("; ")))
        }

        pub(crate) fn is_empty(&self) -> bool {
            true
        }

        #[cfg(feature = "json")]
        pub(crate) fn check_json(&self, _: &serde_json::Value) -> Result<()> {
            Ok(())
        }

        #[cfg(feature = "avro")]
        pub(crate) fn check_avro_schema<'a>(
            &self,
            _: impl IntoIterator<Item = &'a apache_avro::Schema>,
        ) -> Result<()> {
            Ok(())
        }

        #[cfg(feature = "avro")]
        pub(crate) fn check_avro(&self, _: &apache_avro::types::Value) -> Result<()> {
            Ok(())
        }

        #[cfg(feature = "protobuf")]
        pub(crate) fn check_protobuf_types(
            &self,
            _: impl IntoIterator<Item = prost_reflect::MessageDescriptor>,
        ) -> Result<()> {
            Ok(())
        }

        #[cfg(feature = "protobuf")]
        pub(crate) fn check_protobuf(&self, _: &prost_reflect::DynamicMessage) -> Result<()> {
            Ok(())
        }
    }
}

#[cfg(feature = "cel")]
#[cfg_attr(
    not(any(feature = "avro", feature = "json", feature = "protobuf")),
    allow(dead_code)
)]
mod engine;

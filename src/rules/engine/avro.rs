use std::collections::{BTreeSet, HashMap};

use apache_avro::Schema;
use apache_avro::schema::InnerDecimalSchema;
use apache_avro::types::Value;
use cel::common::types::{
    CelBool, CelBytes, CelDouble, CelInt, CelList, CelMap, CelMapKey, CelNull, CelString,
};
use cel::common::value::Val;

use super::{CompiledRules, Unsupported};
use crate::error::Result;

impl CompiledRules {
    /// Refuse a rule that names a field whose type CEL has no value for.
    /// `schemata` is the writer schema and everything it references.
    pub(crate) fn check_avro_schema<'a>(
        &self,
        schemata: impl IntoIterator<Item = &'a Schema>,
    ) -> Result<()> {
        if self.is_empty() {
            return Ok(());
        }
        let mut found = Found::default();
        let mut root = false;
        for (i, schema) in schemata.into_iter().enumerate() {
            let unsupported = found.walk(schema);
            root |= i == 0 && unsupported;
        }
        // A named decimal or duration can be used by name elsewhere.
        for (field, target) in &found.refs {
            if found.named.contains(target) {
                found.fields.insert(field.clone());
            }
        }
        self.refuse_reading(&found.fields, root)
    }

    pub(crate) fn check_avro(&self, record: &Value) -> Result<()> {
        if self.is_empty() || is_null(record) {
            return Ok(());
        }
        self.check(|| convert(record))
    }
}

fn is_null(value: &Value) -> bool {
    match value {
        Value::Null => true,
        Value::Union(_, inner) => is_null(inner),
        _ => false,
    }
}

#[derive(Default)]
struct Found {
    /// Record fields holding an unsupported type, at any depth of collection.
    fields: BTreeSet<String>,
    /// Unsupported named types, by unqualified name: a clash only refuses more.
    named: BTreeSet<String>,
    /// Field name and the unqualified name of a type it refers to.
    refs: Vec<(String, String)>,
}

impl Found {
    /// Whether a value of `schema`, short of a record's fields, is unsupported.
    fn walk(&mut self, schema: &Schema) -> bool {
        match schema {
            Schema::Decimal(decimal) => {
                if let InnerDecimalSchema::Fixed(fixed) = &decimal.inner {
                    self.named.insert(fixed.name.name().to_owned());
                }
                true
            }
            Schema::Duration(fixed) => {
                self.named.insert(fixed.name.name().to_owned());
                true
            }
            Schema::BigDecimal
            | Schema::TimestampMillis
            | Schema::TimestampMicros
            | Schema::TimestampNanos
            | Schema::LocalTimestampMillis
            | Schema::LocalTimestampMicros
            | Schema::LocalTimestampNanos => true,
            Schema::Array(array) => self.walk(&array.items),
            Schema::Map(map) => self.walk(&map.types),
            Schema::Union(union) => union
                .variants()
                .iter()
                .fold(false, |found, variant| self.walk(variant) | found),
            Schema::Record(record) => {
                for field in &record.fields {
                    if self.walk(&field.schema) {
                        self.fields.insert(field.name.clone());
                    }
                    collect_refs(&field.schema, &field.name, &mut self.refs);
                }
                false
            }
            _ => false,
        }
    }
}

fn collect_refs(schema: &Schema, field: &str, refs: &mut Vec<(String, String)>) {
    match schema {
        Schema::Ref { name } => refs.push((field.to_owned(), name.name().to_owned())),
        Schema::Array(array) => collect_refs(&array.items, field, refs),
        Schema::Map(map) => collect_refs(&map.types, field, refs),
        Schema::Union(union) => {
            for variant in union.variants() {
                collect_refs(variant, field, refs);
            }
        }
        _ => {}
    }
}

/// `value` as CEL sees it, borrowing its strings and bytes.
fn convert(value: &Value) -> Box<dyn Val + '_> {
    match value {
        Value::Null => Box::new(CelNull),
        Value::Boolean(b) => Box::new(CelBool::from(*b)),
        // Dates and times of day are plain numbers, as in Confluent's clients.
        Value::Int(i) | Value::Date(i) | Value::TimeMillis(i) => {
            Box::new(CelInt::from(i64::from(*i)))
        }
        Value::Long(l) | Value::TimeMicros(l) => Box::new(CelInt::from(*l)),
        Value::Float(f) => Box::new(CelDouble::from(f64::from(*f))),
        Value::Double(d) => Box::new(CelDouble::from(*d)),
        Value::Bytes(b) | Value::Fixed(_, b) => Box::new(CelBytes::from(b.as_slice())),
        Value::String(s) | Value::Enum(_, s) => Box::new(CelString::from(s.as_str())),
        Value::Uuid(u) => Box::new(CelString::from(u.to_string())),
        Value::Union(_, inner) => convert(inner),
        Value::Array(items) => {
            Box::new(CelList::from(items.iter().map(convert).collect::<Vec<_>>()))
        }
        Value::Map(entries) => Box::new(CelMap::from(
            entries
                .iter()
                .map(|(k, v)| (CelMapKey::from(k.as_str()), convert(v)))
                .collect::<HashMap<_, _>>(),
        )),
        Value::Record(fields) => Box::new(CelMap::from(
            fields
                .iter()
                .map(|(k, v)| (CelMapKey::from(k.as_str()), convert(v)))
                .collect::<HashMap<_, _>>(),
        )),
        Value::Decimal(_)
        | Value::BigDecimal(_)
        | Value::Duration(_)
        | Value::TimestampMillis(_)
        | Value::TimestampMicros(_)
        | Value::TimestampNanos(_)
        | Value::LocalTimestampMillis(_)
        | Value::LocalTimestampMicros(_)
        | Value::LocalTimestampNanos(_) => Box::new(Unsupported),
    }
}

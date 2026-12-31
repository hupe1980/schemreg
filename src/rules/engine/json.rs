use std::collections::HashMap;

use cel::common::types::{
    CelBool, CelDouble, CelInt, CelList, CelMap, CelMapKey, CelNull, CelString, CelUInt,
};
use cel::common::value::Val;
use serde_json::Value;

use super::{CompiledRules, Unsupported};
use crate::error::Result;

impl CompiledRules {
    pub(crate) fn check_json(&self, record: &Value) -> Result<()> {
        if self.is_empty() || record.is_null() {
            return Ok(());
        }
        self.check(|| convert(record))
    }
}

/// `value` as CEL sees it, borrowing its strings.
fn convert(value: &Value) -> Box<dyn Val + '_> {
    match value {
        Value::Null => Box::new(CelNull),
        Value::Bool(b) => Box::new(CelBool::from(*b)),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Box::new(CelInt::from(i))
            } else if let Some(u) = n.as_u64() {
                Box::new(CelUInt::from(u))
            } else if let Some(f) = n.as_f64() {
                Box::new(CelDouble::from(f))
            } else {
                Box::new(Unsupported)
            }
        }
        Value::String(s) => Box::new(CelString::from(s.as_str())),
        Value::Array(items) => {
            Box::new(CelList::from(items.iter().map(convert).collect::<Vec<_>>()))
        }
        Value::Object(fields) => Box::new(CelMap::from(
            fields
                .iter()
                .map(|(k, v)| (CelMapKey::from(k.as_str()), convert(v)))
                .collect::<HashMap<_, _>>(),
        )),
    }
}

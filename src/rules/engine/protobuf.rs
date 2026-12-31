use std::any::Any;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt;

use cel::common::traits::Indexer;
use cel::common::types::{
    CelBool, CelBytes, CelDouble, CelInt, CelList, CelMap, CelMapKey, CelNull, CelString, CelUInt,
    DYN_TYPE, STRING_TYPE, Type,
};
use cel::common::value::{CowVal, StaticVal, Val};
use cel::{Env, ExecutionError};
use prost_reflect::{
    DynamicMessage, FieldDescriptor, Kind, MapKey, MessageDescriptor, ReflectMessage, Value,
};

use super::{CompiledRules, HAS, Unsupported};
use crate::error::Result;

impl CompiledRules {
    /// Refuse a rule that names a field whose type CEL has no value for, in
    /// `messages` or any message they contain.
    pub(crate) fn check_protobuf_types(
        &self,
        messages: impl IntoIterator<Item = MessageDescriptor>,
    ) -> Result<()> {
        if self.is_empty() {
            return Ok(());
        }
        let mut pending: Vec<_> = messages.into_iter().collect();
        let mut seen = HashSet::new();
        let mut fields = BTreeSet::new();
        while let Some(message) = pending.pop() {
            if !seen.insert(message.full_name().to_owned()) {
                continue;
            }
            // A record can also be of a nested type no field refers to.
            pending.extend(message.child_messages().filter(|m| !m.is_map_entry()));
            for field in message.fields() {
                let Kind::Message(mut kind) = field.kind() else {
                    continue;
                };
                if field.is_map() {
                    match kind.map_entry_value_field().kind() {
                        Kind::Message(value) => kind = value,
                        _ => continue,
                    }
                }
                if is_unsupported(kind.full_name()) {
                    fields.insert(field.name().to_owned());
                } else {
                    pending.push(kind);
                }
            }
        }
        self.refuse_reading(&fields, false)
    }

    pub(crate) fn check_protobuf(&self, record: &DynamicMessage) -> Result<()> {
        if self.is_empty() {
            return Ok(());
        }
        self.check(|| Box::new(MessageVal(record.clone())))
    }
}

type Converted = std::result::Result<Box<dyn Val>, ExecutionError>;

/// A message. Fields are converted when an expression reads them; an unset one
/// reads as its default, and only `has()` tells the two apart.
#[derive(Clone)]
struct MessageVal(DynamicMessage);

static MESSAGE_TYPE: Type = Type::new_unspecified_type("message");

impl fmt::Debug for MessageVal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("MessageVal")
    }
}

impl MessageVal {
    fn field(&self, name: &str) -> std::result::Result<FieldDescriptor, ExecutionError> {
        // Not `NoSuchKey`, which a guard takes for an absent field: a message
        // type without the field is a rule for some other message.
        self.0
            .descriptor()
            .get_field_by_name(name)
            .ok_or_else(|| ExecutionError::InternalError("no such field".into()))
    }
}

impl Val for MessageVal {
    fn get_type(&self) -> &Type {
        &MESSAGE_TYPE
    }

    fn cel_type() -> &'static Type {
        &MESSAGE_TYPE
    }

    fn as_indexer<'b, 'v>(&'b self) -> Option<&'b (dyn Indexer + 'v)>
    where
        Self: 'v,
    {
        Some(self)
    }

    fn equals(&self, other: &dyn Val) -> bool {
        other.downcast_ref::<Self>().is_some_and(|o| o.0 == self.0)
    }

    fn clone_as_boxed<'v>(&self) -> Box<dyn Val + 'v> {
        Box::new(self.clone())
    }

    fn as_any(&self) -> Option<&dyn Any> {
        Some(self)
    }
}

impl StaticVal for MessageVal {}

impl Indexer for MessageVal {
    fn get<'b, 'v>(&'b self, name: &dyn Val) -> std::result::Result<CowVal<'b, 'v>, ExecutionError>
    where
        Self: 'v,
    {
        let name = name
            .downcast_ref::<CelString<'_>>()
            .ok_or(ExecutionError::MissingArgumentOrTarget)?;
        let field = self.field(name.inner())?;
        if !self.0.has_field(&field) && reads_as_null(&field) {
            return Ok(CowVal::owned(CelNull));
        }
        convert(&self.0.get_field(&field)).map(CowVal::Owned)
    }

    fn steal<'v>(
        self: Box<Self>,
        name: &dyn Val,
    ) -> std::result::Result<Box<dyn Val + 'v>, ExecutionError>
    where
        Self: 'v,
    {
        self.get(name).map(CowVal::into_owned)
    }
}

/// Declare `has(message.field)`, which the compiler rewrites to this call.
pub(super) fn declare(env: &mut Env) -> std::result::Result<(), String> {
    env.add_overload_with(HAS, HAS, vec![DYN_TYPE, STRING_TYPE], |args| {
        let [operand, field] = args.as_slice() else {
            return Err(ExecutionError::MissingArgumentOrTarget);
        };
        if let Some(message) = operand.downcast_ref::<MessageVal>() {
            let name = field
                .downcast_ref::<CelString<'_>>()
                .ok_or(ExecutionError::MissingArgumentOrTarget)?;
            let present = message.0.has_field(&message.field(name.inner())?);
            return Ok(CowVal::owned(CelBool::from(present)));
        }
        let indexer = operand
            .as_indexer()
            .ok_or(ExecutionError::MissingArgumentOrTarget)?;
        match indexer.get(field.as_ref()) {
            Ok(_) => Ok(CowVal::owned(CelBool::from(true))),
            Err(ExecutionError::NoSuchKey(_)) => Ok(CowVal::owned(CelBool::from(false))),
            Err(e) => Err(e),
        }
    })
    .map_err(|_| "has() cannot be declared".to_owned())
}

/// CEL reads an unset wrapper as null, not as zero.
fn reads_as_null(field: &FieldDescriptor) -> bool {
    matches!(field.kind(), Kind::Message(m) if !field.is_list() && !field.is_map()
        && (is_wrapper(m.full_name()) || m.full_name() == "google.protobuf.Value"))
}

fn is_wrapper(name: &str) -> bool {
    matches!(
        name.strip_prefix("google.protobuf."),
        Some(
            "BoolValue"
                | "BytesValue"
                | "DoubleValue"
                | "FloatValue"
                | "Int32Value"
                | "Int64Value"
                | "StringValue"
                | "UInt32Value"
                | "UInt64Value"
        )
    )
}

fn is_unsupported(name: &str) -> bool {
    matches!(
        name,
        // Times, and content whose type is not at hand.
        "google.protobuf.Timestamp" | "google.protobuf.Duration" | "google.protobuf.Any"
    )
}

fn convert(value: &Value) -> Converted {
    Ok(match value {
        Value::Bool(b) => Box::new(CelBool::from(*b)),
        Value::I32(i) | Value::EnumNumber(i) => Box::new(CelInt::from(i64::from(*i))),
        Value::I64(i) => Box::new(CelInt::from(*i)),
        Value::U32(u) => Box::new(CelUInt::from(u64::from(*u))),
        Value::U64(u) => Box::new(CelUInt::from(*u)),
        Value::F32(f) => Box::new(CelDouble::from(f64::from(*f))),
        Value::F64(f) => Box::new(CelDouble::from(*f)),
        Value::String(s) => Box::new(CelString::from(s.clone())),
        Value::Bytes(b) => Box::new(CelBytes::from(b.to_vec())),
        Value::Message(m) => return convert_message(m),
        Value::List(items) => Box::new(CelList::from(
            items
                .iter()
                .map(convert)
                .collect::<std::result::Result<Vec<_>, _>>()?,
        )),
        Value::Map(entries) => Box::new(CelMap::from(
            entries
                .iter()
                .map(|(k, v)| Ok((key(k), convert(v)?)))
                .collect::<std::result::Result<HashMap<_, _>, ExecutionError>>()?,
        )),
    })
}

fn key(key: &MapKey) -> CelMapKey<'static> {
    match key {
        MapKey::Bool(b) => CelMapKey::from(*b),
        MapKey::I32(i) => CelMapKey::from(i64::from(*i)),
        MapKey::I64(i) => CelMapKey::from(*i),
        MapKey::U32(u) => CelMapKey::from(u64::from(*u)),
        MapKey::U64(u) => CelMapKey::from(*u),
        MapKey::String(s) => CelMapKey::from(s.clone()),
    }
}

/// Well-known types have CEL values of their own.
fn convert_message(message: &DynamicMessage) -> Converted {
    let descriptor = message.descriptor();
    let name = descriptor.full_name();
    let field = |n: u32| message.get_field_by_number(n);
    let unreadable = || ExecutionError::InternalError("unreadable well-known type".into());
    Ok(match name {
        _ if is_wrapper(name) => return convert(&*field(1).ok_or_else(unreadable)?),
        // struct_value, list_value, or a scalar: whichever is set.
        "google.protobuf.Value" => match message.fields().next() {
            Some((f, v)) if f.name() != "null_value" => return convert(v),
            _ => Box::new(CelNull),
        },
        "google.protobuf.Struct" | "google.protobuf.ListValue" => {
            return convert(&*field(1).ok_or_else(unreadable)?);
        }
        _ if is_unsupported(name) => Box::new(Unsupported),
        _ => Box::new(MessageVal(message.clone())),
    })
}

//! One pre-registered schema behind plain counters, for benchmarks and fuzzing.
use schemreg::{
    Result, Schema, SchemaId, SchemaReference, SchemaRegError, SchemaRegistryClient, SchemaType,
    SchemaVersion,
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

pub struct Registry {
    pub schema: Schema,
    pub reads: AtomicUsize,
}

impl Registry {
    pub fn new(kind: SchemaType, text: &str) -> Self {
        Self {
            schema: Schema::new(42u32, kind, text),
            reads: AtomicUsize::new(0),
        }
    }
}

impl SchemaRegistryClient for Registry {
    async fn lookup_schema(
        &self,
        subject: &str,
        text: &str,
        kind: SchemaType,
        refs: &[SchemaReference],
    ) -> Result<Option<Arc<Schema>>> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        Ok((matches!(subject, "orders-value" | "orders-key")
            && text == self.schema.schema.as_ref()
            && kind == self.schema.schema_type
            && refs.is_empty())
        .then(|| Arc::new(self.schema.clone())))
    }
    async fn get_schema_by_id(&self, id: SchemaId) -> Result<Arc<Schema>> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        if self.schema.id == Some(id) {
            Ok(Arc::new(self.schema.clone()))
        } else {
            Err(SchemaRegError::api(40403, "unknown schema"))
        }
    }
    async fn get_latest_schema(&self, _: &str) -> Result<Arc<Schema>> {
        Err(SchemaRegError::not_supported("exact lookup only"))
    }
    async fn get_schema_by_version(&self, _: &str, _: SchemaVersion) -> Result<Arc<Schema>> {
        Err(SchemaRegError::not_supported("exact lookup only"))
    }
    async fn register_schema(
        &self,
        _: &str,
        _: &str,
        _: SchemaType,
        _: &[SchemaReference],
    ) -> Result<SchemaId> {
        panic!("this example must never register a schema")
    }
}

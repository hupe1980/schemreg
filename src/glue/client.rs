//! AWS Glue Schema Registry SDK client.
//!
//! Available when the `glue` feature is enabled.

use std::fmt;
use std::time::Duration;

use super::error::map_sdk_error;
use super::{GlueDataFormat, GlueSchema, GlueSchemaRegistryClient, GlueSchemaVersionId};
use crate::error::{Result, SchemaRegError};
use std::sync::Arc;

/// Default registry name used by the AWS Glue Schema Registry.
const DEFAULT_REGISTRY_NAME: &str = "default-registry";

/// Maximum number of polling attempts when waiting for a schema version
/// to reach `AVAILABLE` during lookup or registration.
const DEFAULT_POLL_MAX_ATTEMPTS: u32 = 10;

/// Delay between polling attempts.
const DEFAULT_POLL_INTERVAL: Duration = Duration::from_secs(3);

/// AWS SDK client for the [AWS Glue Schema Registry](https://docs.aws.amazon.com/glue/latest/dg/schema-registry.html).
pub struct AwsGlueSchemaRegistry {
    client: aws_sdk_glue::Client,
    registry_name: String,
    auto_register: bool,
    poll_max_attempts: u32,
    poll_interval: Duration,
}

impl AwsGlueSchemaRegistry {
    /// Create a client with the given Glue SDK client and registry name.
    pub fn new(client: aws_sdk_glue::Client, registry_name: impl Into<String>) -> Self {
        Self {
            client,
            registry_name: registry_name.into(),
            auto_register: false,
            poll_max_attempts: DEFAULT_POLL_MAX_ATTEMPTS,
            poll_interval: DEFAULT_POLL_INTERVAL,
        }
    }

    /// Create a client from an AWS SDK config, using the default registry.
    pub fn from_config(config: &aws_config::SdkConfig) -> Self {
        Self::new(aws_sdk_glue::Client::new(config), DEFAULT_REGISTRY_NAME)
    }

    /// Create a builder for advanced configuration.
    pub fn builder(client: aws_sdk_glue::Client) -> AwsGlueSchemaRegistryBuilder {
        AwsGlueSchemaRegistryBuilder {
            client,
            registry_name: DEFAULT_REGISTRY_NAME.to_string(),
            auto_register: false,
            poll_max_attempts: DEFAULT_POLL_MAX_ATTEMPTS,
            poll_interval: DEFAULT_POLL_INTERVAL,
        }
    }

    /// The registry name this client targets.
    pub fn registry_name(&self) -> &str {
        &self.registry_name
    }

    /// Whether registration may create a missing schema.
    pub fn auto_register(&self) -> bool {
        self.auto_register
    }

    fn schema_id(&self, schema_name: &str) -> aws_sdk_glue::types::SchemaId {
        aws_sdk_glue::types::SchemaId::builder()
            .schema_name(schema_name)
            .registry_name(&self.registry_name)
            .build()
    }

    async fn wait_for_available(
        &self,
        schema_version_id: &str,
    ) -> Result<aws_sdk_glue::operation::get_schema_version::GetSchemaVersionOutput> {
        for attempt in 0..self.poll_max_attempts {
            let response = self
                .client
                .get_schema_version()
                .schema_version_id(schema_version_id)
                .send()
                .await
                .map_err(map_sdk_error)?;

            match response.status() {
                Some(aws_sdk_glue::types::SchemaVersionStatus::Available) => {
                    return Ok(response);
                }
                Some(aws_sdk_glue::types::SchemaVersionStatus::Failure) => {
                    return Err(SchemaRegError::invalid_state(
                        "schema version registration failed (status: FAILURE)",
                    ));
                }
                Some(aws_sdk_glue::types::SchemaVersionStatus::Deleting) => {
                    return Err(SchemaRegError::invalid_state(
                        "schema version is being deleted",
                    ));
                }
                Some(_) | None => {
                    if attempt + 1 < self.poll_max_attempts {
                        tokio::time::sleep(self.poll_interval).await;
                    }
                }
            }
        }
        Err(SchemaRegError::invalid_state(format!(
            "schema version did not reach AVAILABLE status after {} attempts",
            self.poll_max_attempts
        )))
    }

    fn convert_data_format(format: &aws_sdk_glue::types::DataFormat) -> Result<GlueDataFormat> {
        match format {
            aws_sdk_glue::types::DataFormat::Avro => Ok(GlueDataFormat::Avro),
            aws_sdk_glue::types::DataFormat::Json => Ok(GlueDataFormat::Json),
            aws_sdk_glue::types::DataFormat::Protobuf => Ok(GlueDataFormat::Protobuf),
            other => Err(SchemaRegError::invalid_state(format!(
                "unsupported Glue data format: {other}"
            ))),
        }
    }

    fn to_sdk_data_format(format: GlueDataFormat) -> aws_sdk_glue::types::DataFormat {
        match format {
            GlueDataFormat::Avro => aws_sdk_glue::types::DataFormat::Avro,
            GlueDataFormat::Json => aws_sdk_glue::types::DataFormat::Json,
            GlueDataFormat::Protobuf => aws_sdk_glue::types::DataFormat::Protobuf,
        }
    }

    fn parse_version_id(s: &str) -> Result<GlueSchemaVersionId> {
        s.parse::<GlueSchemaVersionId>().map_err(|e| {
            SchemaRegError::invalid_state(format!("invalid schema version ID from registry: {e}"))
        })
    }

    async fn wait_and_parse_version_id(&self, version_id_str: &str) -> Result<GlueSchemaVersionId> {
        let id = Self::parse_version_id(version_id_str)?;
        self.wait_for_available(version_id_str).await?;
        Ok(id)
    }
}

impl fmt::Debug for AwsGlueSchemaRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AwsGlueSchemaRegistry")
            .field("registry_name", &self.registry_name)
            .field("auto_register", &self.auto_register)
            .finish()
    }
}

impl GlueSchemaRegistryClient for AwsGlueSchemaRegistry {
    async fn get_schema_by_version_id(&self, id: GlueSchemaVersionId) -> Result<Arc<GlueSchema>> {
        let id_str = id.to_string();
        let response = self
            .client
            .get_schema_version()
            .schema_version_id(&id_str)
            .send()
            .await
            .map_err(map_sdk_error)?;

        let data_format = response
            .data_format()
            .ok_or_else(|| {
                SchemaRegError::invalid_state("schema version response missing data_format")
            })
            .and_then(Self::convert_data_format)?;

        let schema_definition = response
            .schema_definition()
            .ok_or_else(|| {
                SchemaRegError::invalid_state("schema version response missing schema_definition")
            })?
            .to_string();

        let mut schema = GlueSchema::new(id, data_format, schema_definition);
        if let Some(arn) = response.schema_arn()
            && let Some(version) = response.version_number()
        {
            schema = schema.with_metadata(arn, version);
        }
        Ok(Arc::new(schema))
    }

    /// Probe AWS Glue for connectivity, credentials, and registry existence.
    ///
    /// Issues `GetRegistry` against the configured registry name — the cheapest
    /// call that exercises credential resolution, network reachability, and the
    /// `glue:GetRegistry` IAM permission.
    async fn health_check(&self) -> Result<()> {
        self.client
            .get_registry()
            .registry_id(
                aws_sdk_glue::types::RegistryId::builder()
                    .registry_name(&self.registry_name)
                    .build(),
            )
            .send()
            .await
            .map_err(map_sdk_error)?;
        Ok(())
    }

    async fn lookup_schema(
        &self,
        schema_name: &str,
        schema: &str,
        data_format: GlueDataFormat,
    ) -> Result<Option<GlueSchemaVersionId>> {
        use aws_sdk_glue::types::SchemaVersionStatus;
        let response = match self
            .client
            .get_schema_by_definition()
            .schema_id(self.schema_id(schema_name))
            .schema_definition(schema)
            .send()
            .await
        {
            Ok(response) => response,
            Err(err)
                if err
                    .as_service_error()
                    .is_some_and(|e| e.is_entity_not_found_exception()) =>
            {
                return Ok(None);
            }
            Err(err) => return Err(map_sdk_error(err)),
        };

        if response.data_format() != Some(&Self::to_sdk_data_format(data_format)) {
            return Err(SchemaRegError::invalid_state(
                "Glue lookup returned a missing or mismatched data format",
            ));
        }
        let id = response.schema_version_id().ok_or_else(|| {
            SchemaRegError::invalid_state("lookup response missing schema_version_id")
        })?;
        match response.status() {
            Some(SchemaVersionStatus::Available) => Self::parse_version_id(id).map(Some),
            Some(SchemaVersionStatus::Pending) => {
                self.wait_and_parse_version_id(id).await.map(Some)
            }
            status => Err(SchemaRegError::invalid_state(format!(
                "unusable Glue schema version status: {status:?}"
            ))),
        }
    }

    async fn register_schema(
        &self,
        schema_name: &str,
        schema: &str,
        data_format: GlueDataFormat,
    ) -> Result<GlueSchemaVersionId> {
        if let Some(id) = self.lookup_schema(schema_name, schema, data_format).await? {
            return Ok(id);
        }

        let register = || {
            self.client
                .register_schema_version()
                .schema_id(self.schema_id(schema_name))
                .schema_definition(schema)
                .send()
        };
        let response = match register().await {
            Ok(response) => response,
            Err(err)
                if self.auto_register
                    && err
                        .as_service_error()
                        .is_some_and(|e| e.is_entity_not_found_exception()) =>
            {
                match self
                    .client
                    .create_schema()
                    .registry_id(
                        aws_sdk_glue::types::RegistryId::builder()
                            .registry_name(&self.registry_name)
                            .build(),
                    )
                    .schema_name(schema_name)
                    .data_format(Self::to_sdk_data_format(data_format))
                    .compatibility(aws_sdk_glue::types::Compatibility::Backward)
                    .schema_definition(schema)
                    .send()
                    .await
                {
                    Ok(created) => {
                        let id = created.schema_version_id().ok_or_else(|| {
                            SchemaRegError::invalid_state(
                                "create schema response missing schema_version_id",
                            )
                        })?;
                        return self.wait_and_parse_version_id(id).await;
                    }
                    // A concurrent creator won the race. Try the version once more.
                    Err(err)
                        if err
                            .as_service_error()
                            .is_some_and(|e| e.is_already_exists_exception()) =>
                    {
                        register().await.map_err(map_sdk_error)?
                    }
                    Err(err) => return Err(map_sdk_error(err)),
                }
            }
            Err(err) => return Err(map_sdk_error(err)),
        };
        let id = response.schema_version_id().ok_or_else(|| {
            SchemaRegError::invalid_state("register response missing schema_version_id")
        })?;
        self.wait_and_parse_version_id(id).await
    }
}

/// Builder for [`AwsGlueSchemaRegistry`].
#[must_use = "a builder does nothing until `build` is called"]
pub struct AwsGlueSchemaRegistryBuilder {
    client: aws_sdk_glue::Client,
    registry_name: String,
    auto_register: bool,
    poll_max_attempts: u32,
    poll_interval: Duration,
}

impl AwsGlueSchemaRegistryBuilder {
    /// Set the Glue registry name (default: `"default-registry"`).
    pub fn registry_name(mut self, name: impl Into<String>) -> Self {
        self.registry_name = name.into();
        self
    }

    /// Allow `register_schema` to create missing schemas (default false).
    /// It can still add versions to existing schemas when disabled.
    /// Use [`GlueSchemaRegistryClient::lookup_schema`] for read-only access.
    pub fn auto_register(mut self, enable: bool) -> Self {
        self.auto_register = enable;
        self
    }

    /// Set the maximum number of polling attempts when waiting for a schema
    /// version to become `AVAILABLE` after registration (default: 10).
    pub fn poll_max_attempts(mut self, attempts: u32) -> Self {
        self.poll_max_attempts = attempts;
        self
    }

    /// Set the delay between polling attempts (default: 3 seconds).
    pub fn poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval;
        self
    }

    /// Build the [`AwsGlueSchemaRegistry`] client.
    pub fn build(self) -> AwsGlueSchemaRegistry {
        AwsGlueSchemaRegistry {
            client: self.client,
            registry_name: self.registry_name,
            auto_register: self.auto_register,
            poll_max_attempts: self.poll_max_attempts,
            poll_interval: self.poll_interval,
        }
    }
}

impl fmt::Debug for AwsGlueSchemaRegistryBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AwsGlueSchemaRegistryBuilder")
            .field("registry_name", &self.registry_name)
            .field("auto_register", &self.auto_register)
            .field("poll_max_attempts", &self.poll_max_attempts)
            .field("poll_interval", &self.poll_interval)
            .finish_non_exhaustive()
    }
}

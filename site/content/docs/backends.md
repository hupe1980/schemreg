+++
title = "Kafka schema registries for Rust"
description = "Compare Confluent, Apicurio, Karapace, Redpanda and AWS Glue. Find the Rust client, wire format and read-only lookup method for each registry."
weight = 8
+++

| Registry | Wire format | Status |
|---|---|---|
| **Confluent Schema Registry** | `0x00` + 4-byte ID, `0x01` + 16-byte GUID, or a Kafka header (+ Protobuf index) | ✅ Native client |
| **Karapace** | Confluent-compatible REST, v0 framing | ✅ Use `ConfluentSchemaRegistry` ¹ |
| **Redpanda Schema Registry** | Confluent-compatible REST, v0 framing | ✅ Use `ConfluentSchemaRegistry` ¹ |
| **Apicurio Registry v3** | Confluent framing; group + artifact addressing | ✅ Native v3 client |
| **Apicurio (ccompat)** | Confluent framing and REST | ✅ Use `ConfluentSchemaRegistry` against the ccompat base path |
| **AWS Glue Schema Registry** | `0x03` + compression + 16-byte UUID | ✅ Native SDK client |

¹ The local Docker suite tested Confluent Platform 8.4.0, Karapace 6.2.4,
Redpanda 26.2.1 and Apicurio 3.3.7 on 2026-12-15. It covers Avro registration,
exact lookup, ID and version reads, latest and missing subjects. Only Confluent
returned a GUID in these runs. Run `just registry-matrix` to repeat the checks.

Apicurio was tested with native content IDs, native global IDs and
`/apis/ccompat/v7`. References, data contracts and compatibility rules were not part
of these runs.

Both REST clients share one TLS stack — rustls on aws-lc-rs, the OS trust
store, `add_root_certificate` / `trust_only_root_certificates` /
`identity` / `require_tls13` on the builder. See [Security](@/docs/security.md#tls).

## Confluent vs Apicurio native

Use `ConfluentSchemaRegistry` against Apicurio's ccompat endpoint if you only
need subjects and versions. Use `ApicurioSchemaRegistry` when you need what
ccompat cannot express:

- **group isolation** — Apicurio's multi-tenancy boundary
- **artifact rules** — per-artifact compatibility configuration
- **branch-based version selection**
- **server-side dereferencing** — `?references=DEREFERENCE`, see below

### Content IDs or global IDs

Apicurio numbers both stored content (`contentId`) and versions (`globalId`).
The wire ID is a **contentId** by default — what Apicurio 3's own serdes and its
ccompat API use. Registries written by Apicurio 2-era producers frame global IDs:

```rust,ignore
let registry = ApicurioSchemaRegistry::builder()
    .url("https://registry.example.com")
    .id_kind(ApicurioIdKind::GlobalId)
    .build()?;
```

Producer and consumer must agree; the two sequences diverge as soon as content
repeats.

### What the native v3 client costs

Registry v3 content responses carry no identity headers, so
`get_latest_schema` and `get_schema_by_version` issue **two** requests: version
metadata, then that exact version's content by its global ID. The ID and text
always belong to the same version, even while another producer registers.
A by-ID lookup in contentId mode is also two requests (a version search for the
artifact type, then the content). Each adds a parallel request for the
[references](#schema-references-on-apicurio). `CachedSchemaRegistry` caches the
by-ID result.

An Apicurio ID is an `int64`; the Confluent wire format carries a `u32`.
A registry that has outgrown 4 billion versions cannot be framed at all, and the
client says so rather than truncating into a valid-looking ID that points at a
different schema.

### Schema references on Apicurio

Apicurio keeps a schema's references on a separate route. The client requests
them together with the content, so `Schema::references` is filled and every
decoder resolves references as it does on Confluent. The cost is one extra
request per uncached schema.

Alternatively, let the server inline the referenced content:

```rust,ignore
let registry = ApicurioSchemaRegistry::builder()
    .url("https://registry.example.com")
    .dereference_references(true)     // ?references=DEREFERENCE
    .build()?;
```

This saves the extra request, but the returned text is no longer the text that
was registered. Leave it off for tooling that copies schemas between registries
or computes fingerprints. Turn it on if your references name versions that are
not numbers, which this client cannot address one by one.

### Apicurio-specific behaviour

| Operation | Behaviour |
|---|---|
| `lookup_schema` | `POST /search/versions`, scoped to the group + artifact, **not** canonicalised. Apicurio's content search does not match versions carrying references ([apicurio-registry#6142]), so for those the client compares text and references with the newest 20 versions. No match while older versions exist is `NotSupported`, not "not registered" |
| `delete_subject` | Always permanent — Apicurio has no soft-delete stage, so the `permanent` flag is ignored. The version list is read before the delete rather than fabricated afterwards |
| `delete_version` | Disabled by default server-side; without `apicurio.rest.deletion.artifact-version.enabled=true` the registry answers `405` |
| `get_compatibility` / `set_compatibility` | An empty subject addresses `/admin/rules/COMPATIBILITY`, matching the Confluent client's "empty subject = global default". `set_compatibility` `PUT`s and falls back to `POST` when the rule has never been configured, which is the common case for a fresh artifact |
| `get_subjects` / `get_versions` | Paginated internally at 500 per page and walked to exhaustion — no silent truncation at the first page |

[apicurio-registry#6142]: https://github.com/Apicurio/apicurio-registry/issues/6142

### The subject encoding

Apicurio addresses artifacts as `(group, artifact, version)`; the
`SchemaRegistryClient` trait uses a single `subject` string. The mapping is a
convention:

| Subject string | Group | Artifact |
|---|---|---|
| `"orders-value"` | `"default"` | `"orders-value"` |
| `"mygroup/orders-value"` | `"mygroup"` | `"orders-value"` |

`ArtifactId::to_subject` / `from_subject` encode and decode it, and
`SubjectNameStrategy::ApicurioGroupRecordName { group_id }` produces
group-scoped subjects directly.

This is lossless — `/` is percent-encoded *inside* each component, so an
artifact ID legitimately containing a slash still round-trips.

## AWS Glue read-only lookup

Call `lookup_schema` to get an existing version UUID without writing.
Enable `glue` for the SDK client. Reuse the UUID for [Glue framing](@/docs/wire-formats.md).

```rust
use schemreg::{GlueDataFormat, GlueSchemaRegistryClient};

let version = registry.lookup_schema("orders", definition, GlueDataFormat::Avro).await?;
let id = version.ok_or_else(|| std::io::Error::other("deploy the orders schema first"))?;
```

| Lookup result | Meaning |
|---|---|
| `Ok(Some(id))` | Matching format and available version |
| `Ok(None)` | Glue returned `EntityNotFoundException` on the definition read |
| `Err(error)` | Read failed, format mismatched or version unusable |

Grant `glue:GetSchemaByDefinition` and `glue:GetSchemaVersion` for pending
versions. The cache stores reads by UUID. Definition lookups go to Glue.

`register_schema` can add versions after a confirmed miss, even with
`auto_register(false)`. The flag controls creation of missing schemas.

AWS reference: [`GetSchemaByDefinition`](https://docs.aws.amazon.com/glue/latest/webapi/API_GetSchemaByDefinition.html),
[`RegisterSchemaVersion`](https://docs.aws.amazon.com/glue/latest/webapi/API_RegisterSchemaVersion.html).

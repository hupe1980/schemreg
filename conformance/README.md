# Cross-language wire-format conformance

The fixtures in [`../tests/fixtures/confluent_conformance.json`](../tests/fixtures/confluent_conformance.json)
are produced by the **official** `confluent-kafka-python` 2.16.1 serializers
against Confluent Platform 8.4.0, and each one is read back by the reference's
own deserializer before it is written. `schemreg` does not produce a single
byte of them.

| Placement | Written by |
|---|---|
| v0 prefix — `0x00` + ID | `prefix_schema_id_serializer`, the default |
| header mode — `0x01` + GUID (+ Protobuf indexes) in `__value_schema_id` / `__key_schema_id` | `header_schema_id_serializer` |
| v1 prefix — `0x01` + GUID in the payload | the reference's `SchemaId.guid_to_bytes()`; no Confluent serializer writes it by default |

[`../tests/conformance_fixtures.rs`](../tests/conformance_fixtures.rs) asserts,
for every fixture, that `schemreg`:

1. **decodes** it — the identifier, the Protobuf message-index path, and the
   payload the reference wrote;
2. **re-encodes** it byte-identically — the direction that catches a decoder
   that is merely permissive; and
3. decodes it **through the codecs** to the value the reference serialized.

## Regenerating

```bash
just conformance
```

This starts Kafka (KRaft) and Schema Registry, serialises a sample record per
placement and message shape with the reference serializer, writes the
fixtures, fails if they differ from the committed file, and runs the Rust
assertions.

CI regenerates the fixtures on every run and fails if the committed file drifts.

## Notes

- IDs are assigned by the registry and GUIDs are fingerprints of the schema, so
  a fresh stack reproduces the same fixtures. The Rust tests compare against
  the recorded values, never hard-coded ones.
- `use.deprecated.format: False` is set explicitly. The deprecated format writes
  the index array as plain unsigned varints; the current one ZigZag-encodes
  them. `schemreg` implements the current format only.

## Glue and registry operations

`bash conformance/glue/check.sh` resolves software.amazon.glue:schema-registry-serde
3.0.1 with Maven, checks the AWS jar digests, then runs the Java encoder and
reader with networking disabled. Each row of tests/fixtures/glue.tsv contains
the compression mode, version UUID, body hex and AWS frame hex. Empty, binary
and repetitive inputs each run with and without ZLIB. Rust reads the fixture,
checks the header and returns fresh frames to the Java reader. Compression
streams may differ while reconstructing exactly the same bytes. This check is
also part of `just conformance`. No AWS account or Kafka connection is required
for the Glue cases.

`just registry-matrix` runs the Rust REST clients against pinned disposable
services on random loopback ports. Karapace has a separate Kafka leader
election group and storage topic so it cannot lead the Confluent cluster.
The Avro probes exercise registration, lookup of an earlier version, reads
by ID, version and latest, missing subjects and GUID reads when returned.
The Apicurio probes separate native content IDs, global IDs and ccompat v7.

## Compare benchmark results

Alternate the two checkouts on the same idle host. Keep the toolchain,
features, benchmark code and CPU settings fixed. Save the raw Criterion
directories under one target directory. For example, run the following for
the first control and repeat with candidate1, control2, candidate2, control3
and candidate3 as baseline names.

```sh
cargo bench --locked --features avro,json,protobuf --bench codecs -- \
  'codec/1024/json/prepared' --save-baseline control1
python3 conformance/compare_benchmarks.py target/criterion/codec_1024/json_prepared control candidate
```

Record the two revisions, lockfile digests, compiler and host with the raw
captures. The script flags a review when all three candidate medians are at
least 20% slower. Missing data fails the comparison. This local review
threshold is independent of CI smoke checks.

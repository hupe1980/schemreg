+++
title = "Kafka serialization in Rust with krafka"
description = "Encode Kafka records with krafka, decode schema IDs from headers or prefixes, and handle cache misses outside synchronous callbacks."
weight = 5
+++

`schemreg` produces and consumes [`bytes::Bytes`]. It is not a Kafka client and
never talks to a broker — moving framed bytes to and from a topic is the
client's job. The examples use [krafka](https://github.com/hupe1980/krafka)
0.33, a pure-Rust async Kafka client.

[`bytes::Bytes`]: https://docs.rs/bytes/latest/bytes/struct.Bytes.html

## Produce: encode, then send

schemreg's encoders are async — the first encode for a subject may contact the
registry, later ones hit the cache. Encode, then hand the bytes to the producer:

```rust,ignore
use krafka::producer::Record;
use schemreg::{AvroSchemaEncoder, EncodeTarget, SchemaResolution};

let encoder = AvroSchemaEncoder::builder()
    .registry(Arc::clone(&registry))           // a CachedSchemaRegistry
    .schema(ORDER_SCHEMA)
    .resolution(SchemaResolution::LookupOnly)  // never writes to the registry
    .build()?;

let framed = encoder.encode(order, "orders", EncodeTarget::Value).await?;
producer.send(Record::new("orders", framed).key("order-1")).await?;
```

To put the schema ID in a record header instead — Confluent Platform 8's
placement — use `encode_with_header`; the payload stays unframed:

```rust,ignore
let framed = encoder.encode_with_header(order, "orders", EncodeTarget::Value).await?;
producer
    .send(
        Record::new("orders", framed.payload)
            .key("order-1")
            .header(framed.header_name, framed.header_value),
    )
    .await?;
```

With `.framing(Framing::SchemaGuid)` the header carries the schema GUID, which
is what Confluent's own header serializer writes.

## Consume: poll, then decode

Hand each record's value and headers to a decoder. `WireRecord::from_headers`
picks the schema-id header — the last one, if repeated — and the decoder reads
it before falling back to the payload prefix, as Confluent's deserializers do.
One consumer therefore reads prefix-framed and header-framed producers alike.

```rust,ignore
use schemreg::{AvroSchemaDecoder, EncodeTarget, WireRecord};

let decoder = AvroSchemaDecoder::new(Arc::clone(&registry));

for record in consumer.poll(Duration::from_secs(1)).await? {
    let Some(value) = record.value.clone() else { continue };   // tombstone
    // krafka headers are `(String, Option<Bytes>)`; a null header carries no ID.
    let headers = record.headers.iter().filter_map(|(k, v)| Some((k, v.as_ref()?)));

    let order = decoder
        .decode(WireRecord::from_headers(EncodeTarget::Value, value, headers))
        .await?;
    handle(order);
}
```

Share one `CachedSchemaRegistry` between producer and consumer: subject lookups
and ID lookups then warm the same cache.

## Inside the client's serializer hooks

krafka's `Serializer<T>` is synchronous. Prepare the subject at startup,
then use the encoder's cache-only methods inside the hook.

```rust,ignore
impl<T: Serialize, C: SchemaRegistryClient> Serializer<T> for AvroSerializer<C> {
    fn serialize(&self, topic: &str, _: &mut Headers, value: &T) -> krafka::Result<Bytes> {
        self.encoder
            .try_encode_ser(value, topic, EncodeTarget::Value)
            .map_err(|e| KrafkaError::serialization(e.to_string()))
    }
}

encoder.prepare("orders", EncodeTarget::Value).await?;   // before the first send
```

For a cold encoder, inspect `err.missing_subject()` before converting the
error to a string. Prepare the original topic and target outside the hook.
See `examples/krafka` for header placement.

## How do I defer a schema lookup?

For an async consumer, use `decode_de` after polling. If decoding has to
stay synchronous, keep the record for retry and send only the missing key
to a worker. This example shows the two steps together.

```rust,ignore
let order = match decoder.try_decode_de::<Order>(record.clone()) {
    Ok(order) => order,
    Err(err) => {
        let Some(key) = err.missing_schema_key() else {
            return Err(err);
        };
        // Outside the synchronous callback, on the same decoder.
        decoder.prepare(key).await?;
        decoder.try_decode_de::<Order>(record)?
    }
};
```

The key comes from the selected header or prefix. A malformed header
returns a framing error. If preparation fails, propagate the error.

## Error handling at the boundary

Classify with the predicates, not by message text:

| `schemreg` condition | Predicate | Worth retrying? |
|---|---|---|
| Registry unreachable, HTTP 5xx, 429 | `is_retryable()` | yes — schemreg already retried with back-off; one more attempt at a higher level is reasonable |
| TLS handshake refused | `is_tls_error()` | no — fix the trust configuration |
| Subject or schema not found | `is_not_found()` | no |
| Exchange timeout or transient identity service failure | `is_retryable()` and `is_auth_error()` | yes, within the overall budget |
| Auth rejected | `is_auth_error()` after ruling out retryable failures | no |
| Incompatible or invalid schema | `is_incompatible()`, `is_invalid_schema()` | no |
| Malformed framing | `WireFormat` | no — skip the record; it will not decode next time either |

On the consumer side, a record that fails permanently should be skipped (or
routed to a dead-letter topic) rather than retried, or it stalls its partition.

## Choose the side before decoding

| Kafka input | Prefix framing | Header framing |
|---|---|---|
| Key | Pass the complete key bytes | Use `EncodeTarget::Key` and `__key_schema_id` |
| Value | Pass the complete value bytes | Use `EncodeTarget::Value` and `__value_schema_id` |

Branch on the optional value before constructing a record. A null value on
a compacted topic is a tombstone. Skip value decoding and process the key
independently. A present empty byte string still goes through framing and
codec checks. It can be a valid header-framed payload.

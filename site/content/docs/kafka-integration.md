+++
title = "Kafka serialization in Rust with krafka and rdkafka"
description = "Encode Kafka records with krafka or rdkafka, decode schema IDs from headers or prefixes, and handle cache misses outside synchronous callbacks."
weight = 5
+++

`schemreg` produces and consumes [`bytes::Bytes`]. It is not a Kafka client and
never talks to a broker — moving framed bytes to and from a topic is the
client's job. This page shows [krafka](https://github.com/hupe1980/krafka) 0.44,
a pure-Rust async client, and
[rdkafka](https://github.com/fede1024/rust-rdkafka) 0.40. Both have a complete
program that runs without a broker:
[examples/krafka](https://github.com/hupe1980/schemreg/blob/main/examples/krafka/src/main.rs)
and
[examples/rdkafka](https://github.com/hupe1980/schemreg/blob/main/examples/rdkafka/src/main.rs).

[`bytes::Bytes`]: https://docs.rs/bytes/latest/bytes/struct.Bytes.html

## Produce: encode, then send

Every encoder takes the record's outbound headers as a [`RecordHeaders`] list.
Use a `Vec<(String, Option<Bytes>)>` and convert it for your client. Encode, then
hand the bytes and the headers to the producer:

```rust,ignore
use krafka::producer::Record;
use schemreg::{AvroSchemaEncoder, EncodeTarget, SchemaResolution};

let encoder = AvroSchemaEncoder::builder()
    .registry(Arc::clone(&registry))           // a CachedSchemaRegistry
    .schema(ORDER_SCHEMA)
    .resolution(SchemaResolution::LookupOnly)  // never writes to the registry
    .build()?;

let mut headers: Vec<(String, Option<Bytes>)> = Vec::new();   // or the headers you forward
let framed = encoder.encode(&order, "orders", EncodeTarget::Value, &mut headers).await?;
let record = Record::new("orders", framed).key("order-1").headers(headers.into());
producer.send(record).await?;
```

rdkafka's `OwnedHeaders` can only append, so build it from the finished list:

```rust,ignore
let owned = headers.iter().fold(OwnedHeaders::new(), |all, (key, value)| {
    all.insert(Header { key, value: value.as_deref() })
});
let record = FutureRecord::to("orders").key("order-1").payload(&framed[..]).headers(owned);
```

Pass `()` when a record has no headers and the encoder writes a prefix.

To put the schema ID in a record header instead, which is Confluent Platform 8's
placement, configure the encoder once. The payload stays unframed and the encoder
writes `__value_schema_id` into the headers you pass:

```rust,ignore
let encoder = AvroSchemaEncoder::builder()
    .registry(Arc::clone(&registry))
    .schema(ORDER_SCHEMA)
    .framing(Framing::SchemaGuid)              // what Confluent's header serializer writes
    .placement(SchemaIdPlacement::Header)
    .build()?;
```

### Forwarding a consumed record

A pipeline that consumes a record and re-produces it often forwards the inbound
headers. If the upstream producer used header placement, those headers carry a
`__value_schema_id` for the **upstream** schema. Header-first decoding would pick
it over your new prefix and decode the payload under the wrong schema, possibly
without an error.

Pass the forwarded headers to the encoder and this cannot happen:

| Encoder placement | What happens to that side's schema-ID header |
|---|---|
| `Prefix` (default) | Every copy is removed |
| `Header` | Every copy is replaced by exactly one fresh header |

The other side's header is left alone, and headers change only after the encode
succeeds.

## Consume: poll, then decode

Hand each record's value and headers to a decoder. `WireRecord::from_header_iter`
takes `(name, Option<value>)` pairs and picks the schema-ID header, the last one if
repeated. The decoder reads it before the payload prefix, as Confluent's
deserializers do.
One consumer therefore reads prefix-framed and header-framed producers alike.

```rust,ignore
use schemreg::{AvroSchemaDecoder, EncodeTarget, WireRecord};

let decoder = AvroSchemaDecoder::new(Arc::clone(&registry));

for record in consumer.poll(Duration::from_secs(1)).await? {
    let Some(value) = record.value.clone() else { continue };   // tombstone
    let headers = record.headers.iter().map(|(k, v)| (k, v.map(|v| &v[..])));
    let record = WireRecord::from_header_iter(EncodeTarget::Value, value, headers);
    let order: Order = decoder.decode(record).await?;
    handle(order);
}
```

A null header value carries no ID. With rdkafka the pairs come from
`msg.headers()`:

```rust,ignore
let pairs = msg.headers().into_iter().flat_map(|h| h.iter()).map(|h| (h.key, h.value));
let record = WireRecord::from_header_iter(EncodeTarget::Value, payload, pairs);
```

If the headers are already in one of the [`RecordHeaders`] lists,
`WireRecord::from_headers(target, value, &headers)` is shorter.

Share one `CachedSchemaRegistry` between producer and consumer: subject lookups
and ID lookups then warm the same cache.

[`RecordHeaders`]: https://docs.rs/schemreg/latest/schemreg/wire/trait.RecordHeaders.html

## Inside the client's serializer hooks

krafka's `Serializer<T>` is synchronous and hands over the record's headers.
Prepare the subject at startup, then use the cache-only `try_encode` inside the
hook. `KrafkaHeaders` is a small newtype that implements [`RecordHeaders`] for
krafka's `Headers`; copy it from the example:

```rust,ignore
impl<T: Serialize, C: SchemaRegistryClient> Serializer<T> for AvroSerializer<C> {
    fn serialize(&self, topic: &str, headers: &mut Headers, value: &T) -> krafka::Result<Bytes> {
        self.encoder
            .try_encode(value, topic, EncodeTarget::Value, KrafkaHeaders(headers))
            .map_err(|e| KrafkaError::serialization(e.to_string()))
    }
}

encoder.prepare("orders", EncodeTarget::Value).await?;   // before the first send
```

A deserializer hook that receives an `is_key` flag maps it with
`EncodeTarget::from_is_key(is_key)`. For a cold encoder, inspect
`err.missing_subject()` before converting the error to a string, and prepare
the original topic and target outside the hook. `examples/krafka` runs both
placements end to end.

## How do I defer a schema lookup?

For an async consumer, call `decode` after polling. If decoding has to
stay synchronous, keep the record for retry and send only the missing key
to a worker. This example shows the two steps together.

```rust,ignore
let order: Order = match decoder.try_decode(record.clone()) {
    Ok(order) => order,
    Err(err) => {
        let Some(key) = err.missing_schema_key() else {
            return Err(err);
        };
        // Outside the synchronous callback, on the same decoder.
        decoder.prepare(key).await?;
        decoder.try_decode(record)?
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
| Malformed framing | `is_wire_format_error()` | no — skip the record; it will not decode next time either |
| Record breaks a data-contract condition | `is_rule_violated()` | no — set the record aside |
| Data-contract rule this crate cannot run | `is_rule_refused()` | no — see [Data contracts](@/docs/data-contracts.md) |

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

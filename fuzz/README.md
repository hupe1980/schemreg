# Offline decoder checks

Install nightly-2026-11-14 Rust and cargo-fuzz 0.13.2. Run `just fuzz-smoke` from the
repository root. This is a debug build with overflow checks and libFuzzer
coverage instrumentation. It runs for 30 seconds with a 64 KiB input cap,
a 1 GiB RSS budget and a five-second timeout per input. The debug smoke
configuration disables sanitizers. Use `cargo +nightly-2026-11-14 fuzz run records
--features codecs fuzz/corpus/records fuzz/seeds -- -max_total_time=300
-max_len=65536 -rss_limit_mb=1024 -timeout=5` for the sanitizer pass on
supported hosts.

| Input | Delegate exercised |
|---|---|
| Raw bytes | Detection, prefix, schema ID and GUID headers, message indexes, borrowed Glue envelope |
| Accepted Confluent frames | Decode and byte-exact reconstruction, indexes after prefix |
| Payload with known ID | Prepared Avro boolean, validating JSON and typed Protobuf decoders |
| Repeated value header | WireRecord selection and the same three decoders |

The five tracked seeds are synthetic. New corpus entries and failures stay
local. Never add production records. Replay a local failure with
`just fuzz-replay PATH`, minimize with `just fuzz-minimize PATH`, then add
the smallest deterministic case to tests/adversarial.rs. The full-width
ZigZag regression originated here. CI runs smoke on pushes, pull requests
and the weekly schedule. The scheduled job also runs `just fuzz-weekly`
for a ten-minute campaign and a coverage replay with llvm-tools-preview.
Only the LLVM profile is uploaded, with seven days of retention. This target does not exercise registry networking,
descriptor compilation, SDK operations or Glue ZLIB expansion.

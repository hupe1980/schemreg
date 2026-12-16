# Public contract review

Install cargo-semver-checks 0.52.0 and run `just api-contract` from a checkout
with the v0.10.0 commit (d7badfd6c3840a59f7a7ca29d7b1f8d5f3ed60a7).
Use the same compiler for both revisions. Each comparison has a 20-minute timeout. A failed comparison or consumer build blocks release.

| Promise | Evidence |
|---|---|
| Empty defaults and separately usable backends and codecs | API diff for core, six individual features and all features, plus the CI feature matrix |
| Downstream implementations and wrapper forwarding | Standalone registry compiled outside the workspace, tests/contract.rs |
| Prepared callbacks and header placement | examples/krafka, tests/sync_codecs.rs and tests/header_decode.rs |
| Default registration, lookup-only writes, latest writer identity | tests/schema_resolution.rs, tests/first_record.rs and tests/json_references.rs |
| Error predicates and retry boundaries | tests/http_behaviour.rs and tests/tls.rs |
| Frame layout | just conformance, tests/glue_fixtures.rs and tests/conformance_fixtures.rs |
| Token refresh and read-only Glue lookup | src/token.rs, tests/tls.rs and tests/glue_lookup.rs |

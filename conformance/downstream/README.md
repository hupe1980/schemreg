# Public contract review

Install cargo-semver-checks 0.51.0 and run `just api-contract` from a checkout
with the v0.9.0 commit (fb7ef5fb2d9f80dd4b398942866973b2f82abb7f).
Allow twenty minutes per cold check. A missing baseline, tool mismatch, failed
consumer, insufficient version bump or timeout holds the candidate. The command keeps reporting
independent failures. Use the same compiler for both sides of each comparison.
The initial review used rustc 1.100.1.

| Promise | Evidence |
|---|---|
| Empty defaults and separately usable backends and codecs | API diff for core, six individual features and all features, plus the CI feature matrix |
| Downstream implementations and wrapper forwarding | Standalone registry compiled outside the workspace, tests/contract.rs |
| Prepared callbacks and header placement | examples/krafka, tests/sync_codecs.rs and tests/header_decode.rs |
| Default registration, lookup-only writes, latest writer identity | tests/schema_resolution.rs, tests/first_record.rs and tests/json_references.rs |
| Error predicates and retry boundaries | tests/http_behaviour.rs and tests/tls.rs |
| Frame layout | just conformance, tests/glue_fixtures.rs and tests/conformance_fixtures.rs |

Call `build_with_token_provider` when constructing the client. A provider can
capture mutable application state. Keeping it out of the builder preserves
the builder’s panic-safety traits without imposing them on the callback.

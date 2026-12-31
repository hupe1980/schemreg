# schemreg task runner — the single source of truth for what "the checks" are.
#
# `.github/workflows/ci.yml` calls these recipes rather than repeating the
# commands, so a check cannot pass locally and fail in CI because the two
# drifted apart. `just ci-parity` fails when a gate recipe has no CI step.
#
#   just            list every recipe
#   just ci         local feature, example, benchmark and documentation checks
#   just ci-full    `ci` plus deny, audit, MSRV and cross-language conformance
#   just pre-commit the fast subset worth running before every commit

set shell := ["bash", "-eu", "-o", "pipefail", "-c"]

export RUSTFLAGS := "-D warnings"
export RUSTDOCFLAGS := "-D warnings"

# Minimum supported Rust version, mirroring `rust-version` in Cargo.toml.
msrv := "1.94.1"

# Each feature on its own, and none: a `cfg`-gated item that only compiles
# with every feature on is a real bug for anyone who enables one backend.
features := "'' confluent apicurio glue avro json protobuf protobuf-dynamic testing cel cel,avro cel,json cel,protobuf"

default:
    @just --list

# Local feature matrix. Cross-platform, live registry and fuzz jobs run separately.
ci: fmt-check clippy test doc examples site-check ci-parity
    @echo "✓ ci passed"

# Include dependency policy, MSRV and cross-language fixtures.
ci-full: ci deny audit msrv conformance
    @echo "✓ ci-full passed"

# The fast subset.
pre-commit: fmt-check
    cargo clippy --all-features --all-targets -- -D warnings

fmt-check:
    cargo fmt --check

fmt:
    cargo fmt

# Lints every target with all features, then the library alone per feature.
clippy:
    #!/usr/bin/env bash
    set -euo pipefail
    cargo clippy --all-features --all-targets -- -D warnings
    for set in {{features}}; do
      echo "── clippy --lib --no-default-features --features '$set'"
      cargo clippy --no-default-features --features "$set" --lib -- -D warnings
    done

# Every test, doctest and bench (benches run once in test mode) with all
# features; then the featureless suite, which covers the feature-off paths.
test:
    cargo test --all-features --all-targets
    cargo test --all-features --doc
    cargo test --no-default-features

# The docs.rs configuration: nightly with `--cfg docsrs`.
doc:
    RUSTDOCFLAGS="-D warnings --cfg docsrs" cargo +nightly doc --all-features --no-deps

# Every example in examples/ is executed, not just compiled — they all run
# offline, and a compiling-but-broken example is still broken
# documentation. No list to keep in sync: a new file is picked up.
examples:
    #!/usr/bin/env bash
    set -euo pipefail
    cargo build --examples --no-default-features
    cargo run -q --locked --features avro,testing --example first_record
    for file in examples/*.rs; do
      name="$(basename "$file" .rs)"
      echo "── example $name"
      cargo run -q --all-features --example "$name"
    done
    # Nested packages: krafka needs a newer toolchain than the crate's MSRV,
    # rdkafka builds librdkafka from C.
    for name in krafka rdkafka; do
      echo "── example $name"
      cargo run -q --locked --manifest-path "examples/$name/Cargo.toml" --target-dir target
    done

# Full Criterion benchmark run.
bench:
    cargo bench --locked --bench wire
    cargo bench --locked --all-features --bench codecs

# Builds the site and resolves internal links. External links need the network:
# run `just site-check-external` by hand.
site-check:
    #!/usr/bin/env bash
    set -euo pipefail
    zola --root site build
    zola --root site check --skip-external-links
    # llms.txt is written by hand: every indexed guide must be in it.
    for page in site/content/docs/[!_]*.md; do
      grep -q '^legacy = true' "$page" && continue
      grep -q "/docs/$(basename "$page" .md)/)" site/static/llms.txt \
        || { echo "✗ $page is missing from site/static/llms.txt"; exit 1; }
    done

site-check-external:
    zola --root site check

site-serve:
    zola --root site serve

deny:
    cargo deny check

audit:
    python3 conformance/audit.py
    python3 conformance/check_dependencies.py
    python3 conformance/test_controls.py

msrv:
    cargo +{{msrv}} check --all-features --all-targets --locked

# CI runs `just ci` itself plus every recipe `ci-full` adds, so the workflow
# cannot silently stop asking a question the local gate asks.
ci-parity:
    #!/usr/bin/env bash
    set -euo pipefail
    missing=0
    extras="$(sed -nE 's/^ci-full: *//p' justfile | tr ' ' '\n' | grep -vx -e ci -e '' | sort -u)"
    [ -n "$extras" ] || { echo "✗ found no ci-full recipes — has it been renamed?"; exit 1; }
    for recipe in ci $extras; do
      if ! grep -qE "run: just ${recipe}\$" .github/workflows/ci.yml; then
        echo "✗ recipe '$recipe' is in the gate but no CI step runs it"; missing=1
      fi
    done
    [ "$missing" = 0 ] && echo "✓ ci and $(echo "$extras" | wc -l | tr -d ' ') ci-full recipes have a CI step"

# Regenerates the wire-format fixtures with the official confluent-kafka
# serializers, fails if they drifted, and decodes them. Needs Docker.
conformance:
    #!/usr/bin/env bash
    set -euo pipefail
    trap 'docker compose -f conformance/docker-compose.yml down -v' EXIT
    docker compose -f conformance/docker-compose.yml up --build --abort-on-container-exit --exit-code-from fixtures
    git diff --exit-code -- tests/fixtures/confluent_conformance.json
    bash conformance/glue/check.sh
    cargo test --all-features --test conformance_fixtures

# Local, isolated registry capability checks.
registry-matrix:
    bash conformance/registries/check.sh

# Bounded offline smoke run. Give libFuzzer a writable corpus separate from seeds.
fuzz-smoke:
    cargo +nightly-2026-11-14 test --locked --manifest-path fuzz/Cargo.toml --bin records
    bash fuzz/run.sh smoke

fuzz-weekly:
    bash fuzz/run.sh weekly
    bash fuzz/run.sh coverage

fuzz-replay input:
    bash fuzz/run.sh replay {{quote(input)}}

fuzz-minimize input:
    bash fuzz/run.sh minimize {{quote(input)}}

# Compare the declared API with the immutable v0.10.0 commit and build consumers.
api-contract:
    python3 conformance/downstream/check.py

contention:
    cargo bench --locked --features avro,json,protobuf --bench contention

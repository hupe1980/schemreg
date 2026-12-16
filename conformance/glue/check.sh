#!/usr/bin/env bash
# Resolve dependencies once, then run both reference directions offline.
set -euo pipefail
image=maven:3.9-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320
work=$(mktemp -d)
trap 'rm -r "$work"' EXIT
resolve() {
    docker run --rm -v "$PWD/conformance/glue:/work:ro" -w /work -v schemreg_maven:/root/.m2 "$image" \
        mvn -B -ntp "$@" org.apache.maven.plugins:maven-dependency-plugin:3.8.1:build-classpath -Dmdep.outputFile=/root/.m2/cp
}

# Shared CI runners can exhaust Maven Central's request quota.
if ! resolve 2>&1 | tee "$work/maven.log"; then
    grep -q 'status code: 429' "$work/maven.log" || exit 1
    resolve --settings /work/mirror.xml
fi

reference() {
    docker run --rm -i --network none --entrypoint sh -v "$PWD/conformance/glue:/work:ro" -w /work \
        -v schemreg_maven:/root/.m2:ro "$image" -ec '
        sha256sum --check jars.sha256 >&2
        exec java -cp "$(cat /root/.m2/cp)" Fixtures.java "$@"
    ' sh "$@"
}
reference </dev/null > "$work/java.tsv"
reference </dev/null > "$work/repeat.tsv"
cmp "$work/java.tsv" "$work/repeat.tsv"
cmp tests/fixtures/glue.tsv "$work/java.tsv"
SCHEMREG_GLUE_OUTPUT="$work/rust.hex" cargo test --locked --all-features --test glue_fixtures
reference verify < "$work/rust.hex"

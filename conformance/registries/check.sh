#!/usr/bin/env bash
# No external endpoints. Publish random loopback ports for this run only.
set -euo pipefail
compose=(docker compose -p "schemreg-matrix-$$" -f conformance/docker-compose.yml -f conformance/registries/compose.yml)
trap '"${compose[@]}" down -v' EXIT
"${compose[@]}" up -d schema-registry karapace redpanda apicurio
for service in schema-registry karapace redpanda apicurio; do
    port=8081
    endpoint=subjects
    if [ "$service" = apicurio ]; then port=8080; endpoint=apis/registry/v3/system/info; fi
    address=$("${compose[@]}" port "$service" "$port")
    [[ "$address" == 127.0.0.1:* ]] || exit 1
    echo "Waiting for $service"
    deadline=$((SECONDS+120))
    until curl --max-time 2 -fs "http://$address/$endpoint" >/dev/null; do
        if (( SECONDS >= deadline )); then echo "$service unavailable" >&2; exit 1; fi
        sleep 1
    done
    case $service in
        schema-registry) export SCHEMREG_TEST_CONFLUENT=${address##*:};;
        karapace) export SCHEMREG_TEST_KARAPACE=${address##*:};;
        redpanda) export SCHEMREG_TEST_REDPANDA=${address##*:};;
        apicurio) export SCHEMREG_TEST_APICURIO=${address##*:};;
    esac
done
cargo test --locked --features confluent,apicurio --test registry_matrix -- --ignored --nocapture

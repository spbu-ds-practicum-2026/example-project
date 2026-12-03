#!/usr/bin/env bash
set -euo pipefail

services=$(cd "$(dirname "$0")/../../.." && pwd)
base=github.com/spbu-ds-practicum-2026/example-project/services

generate() {
    local service=$1 schema=$2 dir=$3 name=$4
    local output="$services/$service/proto/$dir"
    local mapping="M$schema=$base/$service/proto/$dir;$name"
    mkdir -p "$output"
    # Each service is a separate Go module and owns its generated wire types.
    protoc -I "$services/common" --go_out="$output" --go_opt=paths=source_relative \
      --go_opt="$mapping" --go-grpc_out="$output" --go-grpc_opt=paths=source_relative \
      --go-grpc_opt="$mapping" "$schema"
    local schema_dir="${schema%/*}"
    mv "$output/$schema_dir/"*.go "$output/"
    rmdir "$output/$schema_dir"
}

for service in bank-service api-gateway bank-card-adapter; do
    generate "$service" bank-service-api/bank_service.proto bank.v1 bank_v1
done
for service in api-gateway analytics-service; do
    generate "$service" analytics-service-api/analytics_service.proto analytics.v1 analytics_v1
done
for service in api-gateway bank-card-adapter; do
    generate "$service" card-adapter-api/card_adapter.proto cardadapter.v1 cardadapterv1
done

SHELL := /bin/sh
SERVICES := api-gateway bank-service bank-card-adapter analytics-service
TOOLS := $(CURDIR)/.tools
COMPOSE ?= docker compose
.PHONY: tools generate build test test-integration up down up-shards down-shards demo demo-ui load

tools:
	mkdir -p "$(TOOLS)"
	GOBIN="$(TOOLS)" go install github.com/oapi-codegen/oapi-codegen/v2/cmd/oapi-codegen@v2.4.1
	GOBIN="$(TOOLS)" go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.28.1
	GOBIN="$(TOOLS)" go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.2.0

generate: tools
	PATH="$(TOOLS):$$PATH" bash services/common/scripts/generate/generate_protos.sh
	PATH="$(TOOLS):$$PATH" bash services/common/scripts/generate/generate_openapi.sh

build:
	@set -e; for service in $(SERVICES); do go -C services/$$service build -buildvcs=false ./...; done
	@go -C tools/load build -buildvcs=false -o /dev/null .
	@go -C tools/demo build -buildvcs=false -o /dev/null .

test:
	@set -e; for service in $(SERVICES); do go -C services/$$service test -short ./...; done
	@go -C tools/demo test -short ./...

test-integration:
	@set -e; for service in $(SERVICES); do go -C services/$$service test -count=1 -timeout=12m ./...; done
	@go -C tools/demo test -count=1 ./...

up:
	$(COMPOSE) up --build -d --wait

down:
	$(COMPOSE) down

load:
	go -C tools/load run -buildvcs=false . $(ARGS)

up-shards:
	$(COMPOSE) -f docker-compose.yml -f compose.shards.yml up --build -d --wait

down-shards:
	$(COMPOSE) -f docker-compose.yml -f compose.shards.yml --profile third down

demo:
	go -C tools/demo run -buildvcs=false . $(ARGS)

demo-ui:
	@mkdir -p "$(TOOLS)"
	@go -C tools/demo build -buildvcs=false -o "$(TOOLS)/wallet-demo-ui" .
	"$(TOOLS)/wallet-demo-ui" -ui -port 18180 -provider-port 18154 $(ARGS)

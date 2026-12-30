test:
	@./go.test.sh
.PHONY: test

coverage:
	@./go.coverage.sh
.PHONY: coverage

coverage-etcd:
	@./go.coverage.sh --etcd
.PHONY: coverage-etcd

test_fast:
	go test ./...
.PHONY: test_fast

FUZZTIME ?= 1m
fuzz:
	go test ./internal/protocol -run '^$$' -fuzz '^FuzzPacket$$' -fuzztime $(FUZZTIME)
	go test ./internal/protocol -run '^$$' -fuzz '^FuzzManifest$$' -fuzztime $(FUZZTIME)
	go test ./internal/protocol -run '^$$' -fuzz '^FuzzParseProbe$$' -fuzztime $(FUZZTIME)
	go test ./internal/protocol -run '^$$' -fuzz '^FuzzProtectedPacket$$' -fuzztime $(FUZZTIME)
	go test ./internal/imageplan -run '^$$' -fuzz '^FuzzRead$$' -fuzztime $(FUZZTIME)
	go test ./internal/jobs -run '^$$' -fuzz '^FuzzReadRequest$$' -fuzztime $(FUZZTIME)
	go test ./internal/fleet -run '^$$' -fuzz '^FuzzCapability$$' -fuzztime $(FUZZTIME)
.PHONY: fuzz

golden:
	go test ./schema/jsonschema/ ./schema/docs/ -update
.PHONY: golden

docs:
	go run ./examples/service -docs > examples/service/CONFIG.md
.PHONY: docs

example:
	go run ./examples/service
.PHONY: example

tidy:
	go mod tidy
.PHONY: tidy

lint:
	golangci-lint run --fix ./...
.PHONY: lint

fmt:
	golangci-lint fmt ./...
.PHONY: fmt

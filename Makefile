test:
	@./go.test.sh
.PHONY: test

coverage:
	@./go.coverage.sh
.PHONY: coverage

test_fast:
	go test ./...
.PHONY: test_fast

fuzz:
	go test ./internal/protocol -run '^$$' -fuzz '^FuzzPacket$$' -fuzztime 1m
	go test ./internal/protocol -run '^$$' -fuzz '^FuzzManifest$$' -fuzztime 1m
	go test ./internal/protocol -run '^$$' -fuzz '^FuzzParseProbe$$' -fuzztime 1m
	go test ./internal/imageplan -run '^$$' -fuzz '^FuzzRead$$' -fuzztime 1m
	go test ./internal/jobs -run '^$$' -fuzz '^FuzzReadRequest$$' -fuzztime 1m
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

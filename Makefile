TEST?=./...
GOLANGCI := go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0
TFPLUGINDOCS := go run github.com/hashicorp/terraform-plugin-docs/cmd/tfplugindocs@v0.25.0

default: build

build:
	go install

lint:
	$(GOLANGCI) run -c .golangci.yml

fmt:
	$(GOLANGCI) fmt -c .golangci.yml

docs:
	$(TFPLUGINDOCS) generate --provider-name kafka-connect

test:
	go test ./...

testacc:
	KAFKA_CONNECT_URL=http://localhost:8083 TF_LOG=debug TF_ACC=1 go test $(TEST) -v $(TESTARGS) -timeout 120m

.PHONY: build lint fmt docs test testacc

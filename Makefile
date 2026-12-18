TEST?=./...
GOLANGCI := go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0

default: build

build:
	go install

lint:
	$(GOLANGCI) run -c .golangci.yml

fmt:
	$(GOLANGCI) fmt -c .golangci.yml

test:
	go test ./...

testacc:
	KAFKA_CONNECT_URL=http://localhost:8083 TF_LOG=debug TF_ACC=1 go test $(TEST) -v $(TESTARGS) -timeout 120m

.PHONY: build lint fmt test testacc

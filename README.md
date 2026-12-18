# terraform-provider-kafka-connect

[![test](https://github.com/lukasrynt/terraform-provider-kafka-connect/actions/workflows/test.yml/badge.svg)](https://github.com/lukasrynt/terraform-provider-kafka-connect/actions/workflows/test.yml)

A Terraform and OpenTofu provider for managing [Apache Kafka Connect](https://kafka.apache.org/documentation/#connect) connectors.

## Usage

```hcl
terraform {
  required_providers {
    kafka-connect = {
      source = "lukasrynt/kafka-connect"
    }
  }
}

provider "kafka-connect" {
  url = "http://localhost:8083"
}
```

See [docs](docs/) for all provider options and the `kafka-connect_connector` resource.

## Attribution

This provider is a fork of [Mongey/terraform-provider-kafka-connect](https://github.com/Mongey/terraform-provider-kafka-connect), created by Conor Mongey and its contributors, and is distributed under the same [MIT license](LICENSE).

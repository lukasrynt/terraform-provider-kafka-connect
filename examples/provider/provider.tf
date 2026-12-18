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

# Basic auth, mutual TLS and custom headers
provider "kafka-connect" {
  alias = "secured"

  url                 = "https://connect.example.com:8083"
  basic_auth_username = "user"
  basic_auth_password = "password"

  tls_root_ca_file = "/etc/ssl/certs/ca.pem"
  tls_auth_crt     = "/etc/ssl/certs/client.pem"
  tls_auth_key     = "/etc/ssl/private/client-key.pem"

  headers = {
    "X-Team" = "logging"
  }
}

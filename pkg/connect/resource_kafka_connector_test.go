package connect_test

import (
	"errors"
	"fmt"
	"os"
	"regexp"
	"testing"

	"github.com/hashicorp/terraform-plugin-go/tfprotov6"
	"github.com/hashicorp/terraform-plugin-go/tftypes"
	r "github.com/hashicorp/terraform-plugin-testing/helper/resource"
	"github.com/hashicorp/terraform-plugin-testing/terraform"

	"github.com/lukasrynt/terraform-provider-kafka-connect/pkg/client"
)

func TestAccConnectorConfigUpdate(t *testing.T) {
	t.Parallel()

	r.Test(t, r.TestCase{
		PreCheck:                 func() { testAccPreCheck(t) },
		ProtoV6ProviderFactories: testAccProviders(),
		CheckDestroy:             testCheckDestroyed(t, "sqlite-sink"),
		Steps: []r.TestStep{
			{
				Config: testResourceConnectorInitialConfig,
				Check: r.ComposeTestCheckFunc(
					r.TestCheckResourceAttr("kafka-connect_connector.test", "id", "sqlite-sink"),
					testCheckTasksMax(t, "2"),
				),
			},
			{
				Config:            testResourceConnectorInitialConfig,
				ResourceName:      "kafka-connect_connector.test",
				ImportStateVerify: true,
				ImportState:       true,
			},
			{
				Config: testResourceConnectorUpdateConfig,
				Check:  testCheckTasksMax(t, "1"),
			},
			{
				// Delete the connector outside of Terraform to force a recreate
				PreConfig: func() {
					if err := testClient().DeleteConnector(t.Context(), "sqlite-sink"); err != nil {
						t.Fatalf("deleting connector: %v", err)
					}
				},
				Config: testResourceConnectorUpdateConfig,
				Check:  testCheckTasksMax(t, "1"),
			},
		},
	})
}

func TestAccConnectorWithTimeouts(t *testing.T) {
	t.Parallel()

	r.Test(t, r.TestCase{
		PreCheck:                 func() { testAccPreCheck(t) },
		ProtoV6ProviderFactories: testAccProviders(),
		CheckDestroy:             testCheckDestroyed(t, "test-with-timeouts"),
		Steps: []r.TestStep{
			{
				Config: testResourceConnectorWithTimeouts,
				Check: r.ComposeTestCheckFunc(
					r.TestCheckResourceAttr("kafka-connect_connector.test_timeouts", "name", "test-with-timeouts"),
					r.TestCheckResourceAttr("kafka-connect_connector.test_timeouts", "config.tasks.max", "1"),
					r.TestCheckResourceAttrSet("kafka-connect_connector.test_timeouts", "id"),
				),
			},
		},
	})
}

func TestAccConnectorAdoptsExistingWithSameConfig(t *testing.T) {
	t.Parallel()

	r.Test(t, r.TestCase{
		PreCheck:                 func() { testAccPreCheck(t) },
		ProtoV6ProviderFactories: testAccProviders(),
		CheckDestroy:             testCheckDestroyed(t, "adopt-sink"),
		Steps: []r.TestStep{
			{
				// Create the connector outside of Terraform, as a timed out create would
				PreConfig: func() {
					err := testClient().CreateConnector(t.Context(), client.Connector{
						Name:   "adopt-sink",
						Config: testAdoptConnectorConfig(),
					})
					if err != nil {
						t.Fatalf("creating connector: %v", err)
					}
				},
				Config: testResourceConnectorAdopt,
				Check:  r.TestCheckResourceAttr("kafka-connect_connector.adopt", "id", "adopt-sink"),
			},
		},
	})
}

func TestAccConnectorWithURLKnownAfterApply(t *testing.T) {
	t.Parallel()

	r.Test(t, r.TestCase{
		PreCheck:                 func() { testAccPreCheck(t) },
		ProtoV6ProviderFactories: testAccProviders(),
		ExternalProviders: map[string]r.ExternalProvider{
			"terraform": {Source: "terraform.io/builtin/terraform"},
		},
		CheckDestroy: testCheckDestroyed(t, "unknown-url-sink"),
		Steps: []r.TestStep{
			{
				Config: fmt.Sprintf(testResourceConnectorUnknownURL, os.Getenv("KAFKA_CONNECT_URL")),
				Check:  r.TestCheckResourceAttr("kafka-connect_connector.unknown_url", "id", "unknown-url-sink"),
			},
			{
				// Replace terraform_data so the URL is unknown while the existing connector refreshes
				Config: fmt.Sprintf(testResourceConnectorUnknownURL, os.Getenv("KAFKA_CONNECT_URL")+"/"),
				Check:  r.TestCheckResourceAttr("kafka-connect_connector.unknown_url", "id", "unknown-url-sink"),
			},
		},
	})
}

func TestAccConnectorRejectsNullConfigValue(t *testing.T) {
	t.Parallel()

	r.Test(t, r.TestCase{
		PreCheck:                 func() { testAccPreCheck(t) },
		ProtoV6ProviderFactories: testAccProviders(),
		Steps: []r.TestStep{
			{
				Config:      testResourceConnectorNullValue,
				ExpectError: regexp.MustCompile("Null config value"),
			},
		},
	})
}

func TestAccConnectorDetectsSensitiveDrift(t *testing.T) {
	t.Parallel()

	r.Test(t, r.TestCase{
		PreCheck:                 func() { testAccPreCheck(t) },
		ProtoV6ProviderFactories: testAccProviders(),
		CheckDestroy:             testCheckDestroyed(t, "sensitive-sink"),
		Steps: []r.TestStep{
			{
				Config: testResourceConnectorSensitive,
				Check:  r.TestCheckNoResourceAttr("kafka-connect_connector.sensitive", "config.connection.password"),
			},
			{
				// Change the password outside of Terraform
				PreConfig: func() {
					conn, err := testClient().GetConnector(t.Context(), "sensitive-sink")
					if err != nil {
						t.Fatalf("reading connector: %v", err)
					}
					conn.Config["connection.password"] = "changed"
					if err := testClient().UpdateConnector(t.Context(), conn); err != nil {
						t.Fatalf("updating connector: %v", err)
					}
				},
				Config:             testResourceConnectorSensitive,
				PlanOnly:           true,
				ExpectNonEmptyPlan: true,
			},
			{
				// Restore the password from the config
				Config: testResourceConnectorSensitive,
				Check: func(*terraform.State) error {
					conn, err := testClient().GetConnector(t.Context(), "sensitive-sink")
					if err != nil {
						return err
					}
					if conn.Config["connection.password"] != "secret" {
						return fmt.Errorf("password should be restored, got %v", conn.Config["connection.password"])
					}
					return nil
				},
			},
		},
	})
}

func TestConnectorStateUpgradeV0(t *testing.T) {
	t.Parallel()

	server := testServer(t)
	schemas, err := server.GetProviderSchema(t.Context(), &tfprotov6.GetProviderSchemaRequest{})
	if err != nil {
		t.Fatal(err)
	}
	stateType := schemas.ResourceSchemas["kafka-connect_connector"].ValueType()
	nullMap := tftypes.NewValue(tftypes.Map{ElementType: tftypes.String}, nil)

	tests := []struct {
		name     string
		state    string
		expected tftypes.Value
	}{
		{
			name:     "unsets empty config_sensitive",
			state:    `{"id":"a","name":"a","config":{"name":"a"},"config_sensitive":{}}`,
			expected: nullMap,
		},
		{
			name:  "keeps set config_sensitive",
			state: `{"id":"a","name":"a","config":{"name":"a"},"config_sensitive":{"password":"x"}}`,
			expected: tftypes.NewValue(tftypes.Map{ElementType: tftypes.String}, map[string]tftypes.Value{
				"password": tftypes.NewValue(tftypes.String, "x"),
			}),
		},
		{
			name:     "keeps missing config_sensitive",
			state:    `{"id":"a","name":"a","config":{"name":"a"},"config_sensitive":null}`,
			expected: nullMap,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			resp, err := server.UpgradeResourceState(t.Context(), &tfprotov6.UpgradeResourceStateRequest{
				TypeName: "kafka-connect_connector",
				Version:  0,
				RawState: &tfprotov6.RawState{JSON: []byte(tt.state)},
			})
			if err != nil {
				t.Fatal(err)
			}
			if len(resp.Diagnostics) > 0 {
				t.Fatalf("upgrade failed: %v", resp.Diagnostics)
			}
			upgraded, err := resp.UpgradedState.Unmarshal(stateType)
			if err != nil {
				t.Fatal(err)
			}
			var attrs map[string]tftypes.Value
			if err := upgraded.As(&attrs); err != nil {
				t.Fatal(err)
			}
			if !attrs["config_sensitive"].Equal(tt.expected) {
				t.Errorf("expected %v, got %v", tt.expected, attrs["config_sensitive"])
			}
		})
	}
}

func testCheckDestroyed(t *testing.T, name string) r.TestCheckFunc {
	t.Helper()

	return func(*terraform.State) error {
		_, err := testClient().GetConnector(t.Context(), name)
		if errors.Is(err, client.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		return fmt.Errorf("connector %s still exists", name)
	}
}

func testCheckTasksMax(t *testing.T, expected string) r.TestCheckFunc {
	t.Helper()

	return func(*terraform.State) error {
		c, err := testClient().GetConnector(t.Context(), "sqlite-sink")
		if err != nil {
			return err
		}
		if c.Config["tasks.max"] != expected {
			return fmt.Errorf("tasks.max should be %s, got %v: %v", expected, c.Config["tasks.max"], c.Config)
		}
		return nil
	}
}

const testResourceConnectorInitialConfig = `
resource "kafka-connect_connector" "test" {
  name = "sqlite-sink"

  config = {
		"name" = "sqlite-sink"
    "connector.class" = "io.confluent.connect.jdbc.JdbcSinkConnector"
    "tasks.max"       = "2"
    "topics"          = "orders"
    "connection.url"  = "jdbc:sqlite:test.db"
    "auto.create"     = "true"
  }
}
`

const testResourceConnectorUpdateConfig = `
resource "kafka-connect_connector" "test" {
  name = "sqlite-sink"

  config = {
		"name" = "sqlite-sink"
    "connector.class" = "io.confluent.connect.jdbc.JdbcSinkConnector"
    "tasks.max"       = "1"
    "topics"          = "orders"
    "connection.url"  = "jdbc:sqlite:test.db"
    "auto.create"     = "true"
  }

  config_sensitive = {
    "connection.password" = "secret"
  }
}
`

// Test configuration with custom timeouts.
const testResourceConnectorWithTimeouts = `
resource "kafka-connect_connector" "test_timeouts" {
  name = "test-with-timeouts"

  config = {
    "name"            = "test-with-timeouts"
    "connector.class" = "io.confluent.connect.jdbc.JdbcSinkConnector"
    "tasks.max"       = "1"
    "topics"          = "test-topic"
    "connection.url"  = "jdbc:sqlite:test.db"
    "auto.create"     = "true"
  }

  timeouts {
    create = "10m"
    update = "8m"
    delete = "3m"
  }
}
`

func testAdoptConnectorConfig() map[string]any {
	return map[string]any{
		"name":            "adopt-sink",
		"connector.class": "io.confluent.connect.jdbc.JdbcSinkConnector",
		"tasks.max":       "1",
		"topics":          "orders",
		"connection.url":  "jdbc:sqlite:adopt.db",
		"auto.create":     "true",
	}
}

const testResourceConnectorAdopt = `
resource "kafka-connect_connector" "adopt" {
  name = "adopt-sink"

  config = {
    "name"            = "adopt-sink"
    "connector.class" = "io.confluent.connect.jdbc.JdbcSinkConnector"
    "tasks.max"       = "1"
    "topics"          = "orders"
    "connection.url"  = "jdbc:sqlite:adopt.db"
    "auto.create"     = "true"
  }
}
`

const testResourceConnectorUnknownURL = `
resource "terraform_data" "url" {
  input = %q
}

provider "kafka-connect" {
  url = terraform_data.url.output
}

resource "kafka-connect_connector" "unknown_url" {
  name = "unknown-url-sink"

  config = {
    "name"            = "unknown-url-sink"
    "connector.class" = "io.confluent.connect.jdbc.JdbcSinkConnector"
    "tasks.max"       = "1"
    "topics"          = "orders"
    "connection.url"  = "jdbc:sqlite:unknown-url.db"
  }
}
`

const testResourceConnectorNullValue = `
resource "kafka-connect_connector" "null_value" {
  name = "null-value-sink"

  config = {
    "name"            = "null-value-sink"
    "connector.class" = "io.confluent.connect.jdbc.JdbcSinkConnector"
    "transforms"      = null
  }
}
`

const testResourceConnectorSensitive = `
resource "kafka-connect_connector" "sensitive" {
  name = "sensitive-sink"

  config = {
    "name"            = "sensitive-sink"
    "connector.class" = "io.confluent.connect.jdbc.JdbcSinkConnector"
    "tasks.max"       = "1"
    "topics"          = "orders"
    "connection.url"  = "jdbc:sqlite:sensitive.db"
  }

  config_sensitive = {
    "connection.password" = "secret"
  }
}
`

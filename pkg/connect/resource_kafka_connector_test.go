package connect_test

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"testing"

	r "github.com/hashicorp/terraform-plugin-sdk/v2/helper/resource"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/hashicorp/terraform-plugin-sdk/v2/terraform"

	"github.com/lukasrynt/terraform-provider-kafka-connect/pkg/client"
)

func TestAccConnectorConfigUpdate(t *testing.T) {
	t.Parallel()

	p, factories := testAccProvider()
	r.Test(t, r.TestCase{
		PreCheck:          func() { testAccPreCheck(t) },
		ProviderFactories: factories,
		Steps: []r.TestStep{
			{
				Config: testResourceConnectorInitialConfig,
				Check: r.ComposeTestCheckFunc(
					r.TestCheckResourceAttr("kafka-connect_connector.test", "id", "sqlite-sink"),
					testCheckTasksMax(p, "2"),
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
				Check:  testCheckTasksMax(p, "1"),
			},
			{
				// Delete the connector outside of Terraform to force a recreate
				PreConfig: func() {
					err := p.Meta().(*client.Client).DeleteConnector(t.Context(), "sqlite-sink")
					if err != nil {
						t.Fatalf("deleting connector: %v", err)
					}
				},
				Config: testResourceConnectorUpdateConfig,
				Check:  testCheckTasksMax(p, "1"),
			},
		},
	})
}

func TestAccConnectorWithTimeouts(t *testing.T) {
	t.Parallel()

	_, factories := testAccProvider()
	r.Test(t, r.TestCase{
		PreCheck:          func() { testAccPreCheck(t) },
		ProviderFactories: factories,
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

	_, factories := testAccProvider()
	r.Test(t, r.TestCase{
		PreCheck:          func() { testAccPreCheck(t) },
		ProviderFactories: factories,
		Steps: []r.TestStep{
			{
				// Create the connector outside of Terraform, as a timed out create would
				PreConfig: func() {
					c := client.New(client.Config{URL: os.Getenv("KAFKA_CONNECT_URL")})
					err := c.CreateConnector(t.Context(), client.Connector{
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

func TestAccConnectorDetectsSensitiveDrift(t *testing.T) {
	t.Parallel()

	c := client.New(client.Config{URL: os.Getenv("KAFKA_CONNECT_URL")})
	_, factories := testAccProvider()
	r.Test(t, r.TestCase{
		PreCheck:          func() { testAccPreCheck(t) },
		ProviderFactories: factories,
		Steps: []r.TestStep{
			{
				Config: testResourceConnectorSensitive,
				Check:  r.TestCheckNoResourceAttr("kafka-connect_connector.sensitive", "config.connection.password"),
			},
			{
				// Change the password outside of Terraform
				PreConfig: func() {
					conn, err := c.GetConnector(t.Context(), "sensitive-sink")
					if err != nil {
						t.Fatalf("reading connector: %v", err)
					}
					conn.Config["connection.password"] = "changed"
					if err := c.UpdateConnector(t.Context(), conn); err != nil {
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
					conn, err := c.GetConnector(t.Context(), "sensitive-sink")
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

	upgrade := testConnectorResource().StateUpgraders[0].Upgrade
	tests := []struct {
		name     string
		state    map[string]any
		expected map[string]any
	}{
		{
			name:     "unsets empty config_sensitive",
			state:    map[string]any{"name": "a", "config_sensitive": map[string]any{}},
			expected: map[string]any{"name": "a"},
		},
		{
			name:     "keeps set config_sensitive",
			state:    map[string]any{"name": "a", "config_sensitive": map[string]any{"password": "x"}},
			expected: map[string]any{"name": "a", "config_sensitive": map[string]any{"password": "x"}},
		},
		{
			name:     "keeps missing config_sensitive",
			state:    map[string]any{"name": "a"},
			expected: map[string]any{"name": "a"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := upgrade(context.Background(), tt.state, nil)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tt.expected) {
				t.Errorf("expected %v, got %v", tt.expected, got)
			}
		})
	}
}

func testConnectorResource() *schema.Resource {
	p, _ := testAccProvider()
	return p.ResourcesMap["kafka-connect_connector"]
}

func testCheckTasksMax(p *schema.Provider, expected string) r.TestCheckFunc {
	return func(*terraform.State) error {
		c, err := p.Meta().(*client.Client).GetConnector(context.Background(), "sqlite-sink")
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

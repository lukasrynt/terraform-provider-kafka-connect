package connect_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	r "github.com/hashicorp/terraform-plugin-sdk/v2/helper/resource"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/hashicorp/terraform-plugin-sdk/v2/terraform"
	kc "github.com/ricardo-ch/go-kafka-connect/v3/lib/connectors"

	"github.com/Mongey/terraform-provider-kafka-connect/pkg/connect"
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

func testCheckTasksMax(p *schema.Provider, expected string) r.TestCheckFunc {
	return func(*terraform.State) error {
		client := p.Meta().(kc.HighLevelClient)
		c, err := client.GetConnector(kc.ConnectorRequest{Name: "sqlite-sink"})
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

func TestIsRebalanceError(t *testing.T) {
	t.Parallel()

	if !connect.IsRebalanceError(errors.New("rebalance in progress")) {
		t.Error("expected rebalance error to be detected")
	}
	if connect.IsRebalanceError(errors.New("connection timeout")) {
		t.Error("expected normal error to not be detected as rebalance error")
	}
}

func TestWithRebalanceRetry(t *testing.T) {
	t.Parallel()

	t.Run("successful operation after rebalance errors", func(t *testing.T) {
		t.Parallel()

		// Fail twice with a rebalance, then succeed
		calls := 0
		err := connect.WithRebalanceRetry(t.Context(), func() error {
			calls++
			if calls < 3 {
				return errors.New("rebalance in progress")
			}
			return nil
		}, 5*time.Second)
		if err != nil {
			t.Errorf("expected no error, got: %v", err)
		}
		if calls != 3 {
			t.Errorf("expected 3 calls, got %d", calls)
		}
	})

	t.Run("non-rebalance error should not retry", func(t *testing.T) {
		t.Parallel()

		calls := 0
		expectedErr := errors.New("connection timeout")
		err := connect.WithRebalanceRetry(t.Context(), func() error {
			calls++
			return expectedErr
		}, 5*time.Second)
		if !errors.Is(err, expectedErr) {
			t.Errorf("expected error %v, got: %v", expectedErr, err)
		}
		if calls != 1 {
			t.Errorf("expected 1 call, got %d", calls)
		}
	})

	t.Run("timeout should be respected", func(t *testing.T) {
		t.Parallel()

		// Always rebalance to force the timeout
		calls := 0
		start := time.Now()
		err := connect.WithRebalanceRetry(t.Context(), func() error {
			calls++
			return errors.New("rebalance in progress")
		}, 1*time.Second)
		duration := time.Since(start)

		const expectedErr = "timed out waiting for Kafka Connect rebalance to finish: rebalance in progress"
		if err == nil || err.Error() != expectedErr {
			t.Errorf("expected timeout error, got: %v", err)
		}
		// Allow margin for backoff and jitter
		if duration < 800*time.Millisecond || duration > 2500*time.Millisecond {
			t.Errorf("expected timeout around 1s, got %v", duration)
		}
		if calls < 2 {
			t.Errorf("expected at least 2 attempts, got %d", calls)
		}
	})

	t.Run("long timeout allows many retries", func(t *testing.T) {
		t.Parallel()

		calls := 0
		err := connect.WithRebalanceRetry(t.Context(), func() error {
			calls++
			if calls < 5 {
				return errors.New("rebalance in progress")
			}
			return nil
		}, 30*time.Second)
		if err != nil {
			t.Errorf("expected no error, got: %v", err)
		}
		if calls != 5 {
			t.Errorf("expected 5 calls, got %d", calls)
		}
	})

	t.Run("very short timeout fails quickly", func(t *testing.T) {
		t.Parallel()

		// Make the operation outlast the timeout
		calls := 0
		start := time.Now()
		err := connect.WithRebalanceRetry(t.Context(), func() error {
			calls++
			time.Sleep(100 * time.Millisecond)
			return errors.New("rebalance in progress")
		}, 50*time.Millisecond)
		duration := time.Since(start)

		if err == nil {
			t.Error("expected timeout error, got nil")
		}
		if duration > 200*time.Millisecond {
			t.Errorf("expected fast timeout, got %v", duration)
		}
		if calls != 1 {
			t.Errorf("expected 1 call, got %d", calls)
		}
	})
}

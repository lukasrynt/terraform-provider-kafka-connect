package connect_test

import (
	"os"
	"testing"

	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"

	"github.com/lukasrynt/terraform-provider-kafka-connect/pkg/connect"
)

func TestProvider(t *testing.T) {
	t.Parallel()

	if err := connect.Provider().InternalValidate(); err != nil {
		t.Fatalf("err: %s", err)
	}
}

func testAccProvider() (*schema.Provider, map[string]func() (*schema.Provider, error)) {
	p := connect.Provider()
	return p, map[string]func() (*schema.Provider, error){
		"kafka-connect": func() (*schema.Provider, error) { return p, nil },
	}
}

func testAccPreCheck(t *testing.T) {
	t.Helper()

	if os.Getenv("KAFKA_CONNECT_URL") == "" {
		t.Fatal("KAFKA_CONNECT_URL env var must be set")
	}
}

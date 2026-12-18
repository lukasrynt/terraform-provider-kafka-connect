package connect

import (
	"os"
	"testing"

	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
)

var testProvider = Provider()

var testProviderFactories = map[string]func() (*schema.Provider, error){
	"kafka-connect": func() (*schema.Provider, error) { return testProvider, nil },
}

func TestProvider(t *testing.T) {
	if err := Provider().InternalValidate(); err != nil {
		t.Fatalf("err: %s", err)
	}
}

func testAccPreCheck(t *testing.T) {
	connectVar := "KAFKA_CONNECT_URL"
	value := os.Getenv(connectVar)
	if value == "" {
		t.Fatalf("%s env var must be set", connectVar)
	}
}

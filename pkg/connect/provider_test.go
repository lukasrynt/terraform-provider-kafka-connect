package connect_test

import (
	"os"
	"testing"

	"github.com/hashicorp/go-cty/cty"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"

	"github.com/lukasrynt/terraform-provider-kafka-connect/pkg/connect"
)

func TestProvider(t *testing.T) {
	t.Parallel()

	if err := connect.Provider("test").InternalValidate(); err != nil {
		t.Fatalf("err: %s", err)
	}
}

func TestValidateURL(t *testing.T) {
	t.Parallel()

	validate := connect.Provider("test").Schema["url"].ValidateDiagFunc
	tests := []struct {
		url   string
		valid bool
	}{
		{url: "http://localhost:8083", valid: true},
		{url: "https://connect.example.com/", valid: true},
		{url: "https://example.com/kafka-connect", valid: true},
		{url: "", valid: false},
		{url: "localhost:8083", valid: false},
		{url: "ftp://localhost:8083", valid: false},
		{url: "http://", valid: false},
		{url: "http://localhost:8083/connectors", valid: false},
		{url: "http://localhost:8083/connectors/", valid: false},
		{url: "http://%zz", valid: false},
	}
	for _, tt := range tests {
		t.Run(tt.url, func(t *testing.T) {
			t.Parallel()

			diags := validate(tt.url, cty.Path{})
			if diags.HasError() == tt.valid {
				t.Errorf("expected valid=%t, got %v", tt.valid, diags)
			}
		})
	}
}

func testAccProvider() (*schema.Provider, map[string]func() (*schema.Provider, error)) {
	p := connect.Provider("test")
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

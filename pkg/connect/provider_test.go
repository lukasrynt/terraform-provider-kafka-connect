package connect_test

import (
	"os"
	"testing"

	"github.com/hashicorp/terraform-plugin-framework/providerserver"
	"github.com/hashicorp/terraform-plugin-go/tfprotov6"

	"github.com/lukasrynt/terraform-provider-kafka-connect/pkg/client"
	"github.com/lukasrynt/terraform-provider-kafka-connect/pkg/connect"
)

func TestProvider(t *testing.T) {
	t.Parallel()

	resp, err := testServer(t).GetProviderSchema(t.Context(), &tfprotov6.GetProviderSchemaRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Diagnostics) > 0 {
		t.Fatalf("invalid schema: %v", resp.Diagnostics)
	}
}

func testServer(t *testing.T) tfprotov6.ProviderServer {
	t.Helper()

	server, err := testAccProviders()["kafka-connect"]()
	if err != nil {
		t.Fatal(err)
	}
	return server
}

func testAccProviders() map[string]func() (tfprotov6.ProviderServer, error) {
	return map[string]func() (tfprotov6.ProviderServer, error){
		"kafka-connect": providerserver.NewProtocol6WithError(connect.New("test")()),
	}
}

func testAccPreCheck(t *testing.T) {
	t.Helper()

	if os.Getenv("KAFKA_CONNECT_URL") == "" {
		t.Fatal("KAFKA_CONNECT_URL env var must be set")
	}
}

func testClient() *client.Client {
	return client.New(client.Config{URL: os.Getenv("KAFKA_CONNECT_URL")})
}

package main

import (
	"context"
	"flag"
	"log/slog"
	"os"

	"github.com/hashicorp/terraform-plugin-framework/providerserver"

	"github.com/lukasrynt/terraform-provider-kafka-connect/pkg/connect"
)

// version is set by GoReleaser.
var version = "dev"

func main() {
	var debug bool
	flag.BoolVar(&debug, "debug", false, "run the provider with support for debuggers like delve")
	flag.Parse()

	err := providerserver.Serve(context.Background(), connect.New(version), providerserver.ServeOpts{
		Address: "registry.terraform.io/lukasrynt/kafka-connect",
		Debug:   debug,
	})
	if err != nil {
		slog.Error("Serving provider failed", "error", err)
		os.Exit(1)
	}
}

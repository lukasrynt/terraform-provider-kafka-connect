package main

import (
	"github.com/hashicorp/terraform-plugin-sdk/v2/plugin"

	c "github.com/lukasrynt/terraform-provider-kafka-connect/pkg/connect"
)

func main() {
	plugin.Serve(&plugin.ServeOpts{ProviderFunc: c.Provider})
}

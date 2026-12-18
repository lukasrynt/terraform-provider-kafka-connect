package connect

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"time"

	"github.com/hashicorp/terraform-plugin-log/tflog"
	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	kc "github.com/ricardo-ch/go-kafka-connect/v3/lib/connectors"
)

func kafkaConnectorResource() *schema.Resource {
	return &schema.Resource{
		CreateContext: connectorCreate,
		ReadContext:   connectorRead,
		UpdateContext: connectorUpdate,
		DeleteContext: connectorDelete,
		Importer: &schema.ResourceImporter{
			StateContext: setNameFromID,
		},
		Timeouts: &schema.ResourceTimeout{
			Create: schema.DefaultTimeout(60 * time.Second),
			Update: schema.DefaultTimeout(60 * time.Second),
			Delete: schema.DefaultTimeout(60 * time.Second),
		},
		Schema: map[string]*schema.Schema{
			"name": {
				Type:        schema.TypeString,
				Required:    true,
				ForceNew:    true,
				Description: "The name of the connector",
			},
			"config": {
				Type:        schema.TypeMap,
				Optional:    true,
				ForceNew:    false,
				Description: "A map of string k/v attributes.",
			},
			"config_sensitive": {
				Type:        schema.TypeMap,
				Optional:    true,
				ForceNew:    false,
				Sensitive:   true,
				Description: "A map of string k/v attributes which are sensitive, such as passwords.",
			},
		},
	}
}

func setNameFromID(ctx context.Context, d *schema.ResourceData, meta interface{}) ([]*schema.ResourceData, error) {
	connectorName := d.Id()
	tflog.Info(ctx, "Importing connector", map[string]any{"name": connectorName})
	d.Set("name", connectorName)

	return []*schema.ResourceData{d}, nil
}

func connectorCreate(ctx context.Context, d *schema.ResourceData, meta interface{}) diag.Diagnostics {
	c := meta.(kc.HighLevelClient)
	name := nameFromRD(d)

	config, sensitiveCache := configFromRD(d)
	if n, ok := config["name"]; ok && n != name {
		return diag.Errorf("config.name must be identical to the resource name")
	} else if !ok {
		return diag.Errorf("config.name is the mandatory field identical to the resource name")
	}

	req := kc.CreateConnectorRequest{
		ConnectorRequest: kc.ConnectorRequest{
			Name: name,
		},
		Config: config,
	}

	// Use retry logic for CreateConnector to handle race conditions
	// where connector is created but GetConnector returns 409 if called too quickly
	var connectorResponse kc.ConnectorResponse
	err := withRebalanceRetry(ctx, func() error {
		var createErr error
		connectorResponse, createErr = c.CreateConnector(req, true)
		return createErr
	}, d.Timeout(schema.TimeoutCreate))
	if err != nil {
		return diag.FromErr(err)
	}

	tflog.Info(ctx, "Created connector", map[string]any{"name": name})
	newConfFiltered := removeSecondKeysFromFirst(connectorResponse.Config, sensitiveCache)
	d.SetId(name)
	d.Set("config_sensitive", sensitiveCache)
	d.Set("config", newConfFiltered)

	return readWithRetry(ctx, d, meta, d.Timeout(schema.TimeoutCreate))
}

func connectorDelete(ctx context.Context, d *schema.ResourceData, meta interface{}) diag.Diagnostics {
	c := meta.(kc.HighLevelClient)

	name := nameFromRD(d)
	req := kc.ConnectorRequest{
		Name: name,
	}

	tflog.Info(ctx, "Deleting connector", map[string]any{"name": name})

	err := withRebalanceRetry(ctx, func() error {
		_, derr := c.DeleteConnector(req, true)
		return derr
	}, d.Timeout(schema.TimeoutDelete))
	if err != nil {
		return diag.FromErr(err)
	}

	d.SetId("")

	return nil
}

func connectorUpdate(ctx context.Context, d *schema.ResourceData, meta interface{}) diag.Diagnostics {
	c := meta.(kc.HighLevelClient)

	name := nameFromRD(d)

	config, sensitiveCache := configFromRD(d)
	if n, ok := config["name"]; ok && n != name {
		return diag.Errorf("config.name must be identical to the resource name")
	} else if !ok {
		return diag.Errorf("config.name is the mandatory field identical to the resource name")
	}

	tflog.Info(ctx, "Updating connector", map[string]any{"name": name})
	req := kc.CreateConnectorRequest{
		ConnectorRequest: kc.ConnectorRequest{
			Name: name,
		},
		Config: config,
	}

	var conn kc.ConnectorResponse
	var err error
	err = withRebalanceRetry(ctx, func() error {
		conn, err = c.UpdateConnector(req, true)
		return err
	}, d.Timeout(schema.TimeoutUpdate))
	if err != nil {
		return diag.FromErr(err)
	}

	newConfFiltered := removeSecondKeysFromFirst(conn.Config, sensitiveCache)
	tflog.Debug(ctx, "Updated local config", map[string]any{"name": name, "config": newConfFiltered})
	d.Set("config", newConfFiltered)
	d.Set("config_sensitive", sensitiveCache)

	return readWithRetry(ctx, d, meta, d.Timeout(schema.TimeoutUpdate))
}

func connectorRead(ctx context.Context, d *schema.ResourceData, meta interface{}) diag.Diagnostics {
	return diag.FromErr(readConnector(ctx, d, meta))
}

func readConnector(ctx context.Context, d *schema.ResourceData, meta interface{}) error {
	c := meta.(kc.HighLevelClient)

	sensitiveCache := mapFromRD(d, "config_sensitive")
	name := d.Get("name").(string)
	req := kc.ConnectorRequest{
		Name: name,
	}

	tflog.Debug(ctx, "Reading connector", map[string]any{"name": name})
	conn, err := c.GetConnector(req)
	if err != nil {
		return err
	}

	// we do not want the sensitive values to appear in the non-masked 'config' field
	// use cached sensitive values to get the correct keys to remove from the newly read config
	newConfFiltered := removeSecondKeysFromFirst(conn.Config, sensitiveCache)
	d.Set("config_sensitive", sensitiveCache)
	d.Set("config", newConfFiltered)
	tflog.Debug(ctx, "Read connector config", map[string]any{"name": name, "config": newConfFiltered})

	return nil
}

// readWithRetry wraps the connectorRead function with retry functionality that
// will attempt to read the connector again if a rebalance operation is
// detected.
func readWithRetry(ctx context.Context, d *schema.ResourceData, meta interface{}, timeout time.Duration) diag.Diagnostics {
	return diag.FromErr(withRebalanceRetry(ctx, func() error {
		return readConnector(ctx, d, meta)
	}, timeout))
}

// withRebalanceRetry executes the provided function with exponential backoff
// retry logic specifically designed to handle Kafka Connect rebalancing
// scenarios. The timeout parameter specifies how long to wait for rebalancing
// to complete.
func withRebalanceRetry(ctx context.Context, fn func() error, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	backoff := 250 * time.Millisecond
	const maxBackoff = 5 * time.Second
	for {
		err := fn()
		if err == nil {
			return nil
		}
		if !isRebalanceError(err) {
			return err
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out waiting for Kafka Connect rebalance to finish: %w", err)
		}
		jitter := time.Duration(rand.Int63n(int64(backoff / 2)))
		sleep := backoff + jitter
		tflog.Info(ctx, "Kafka Connect rebalance in progress, retrying", map[string]any{"retry_after": sleep.String(), "error": err.Error()})
		time.Sleep(sleep)
		if backoff < maxBackoff {
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		}
	}
}

// isRebalanceError tries to detect the Connect 409 window and related exceptions.
func isRebalanceError(err error) bool {
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "rebalance") ||
		strings.Contains(msg, "rebalanceexpected") ||
		strings.Contains(msg, "rebalance is expected") ||
		strings.Contains(msg, "conflicting operation") {
		return true
	}

	return strings.Contains(msg, "409")
}

// Returns a full config (inclusive of sensitive values) and a config of just the sensitive values
// The first is intended to be passed to CreateConnectorRequest
// The second is intended to preserve knowledge of which keys are sensitive information in the incoming
// ConnectorResponse.Config
func configFromRD(d *schema.ResourceData) (map[string]interface{}, map[string]interface{}) {
	cfg := mapFromRD(d, "config")
	scfg := mapFromRD(d, "config_sensitive")
	config := combineMaps(cfg, scfg)
	return config, scfg
}

func nameFromRD(d *schema.ResourceData) string {
	return d.Get("name").(string)
}

func mapFromRD(d *schema.ResourceData, key string) map[string]interface{} {
	return d.Get(key).(map[string]interface{})
}

// if there are duplicate keys this will always take the kv from second!!!
func combineMaps(first map[string]interface{}, second map[string]interface{}) map[string]interface{} {
	union := make(map[string]interface{})
	for k, v := range first {
		union[k] = v
	}
	for k, v := range second {
		union[k] = v
	}
	return union
}

func removeSecondKeysFromFirst(first map[string]interface{}, second map[string]interface{}) map[string]interface{} {
	for k := range second {
		delete(first, k)
	}
	return first
}

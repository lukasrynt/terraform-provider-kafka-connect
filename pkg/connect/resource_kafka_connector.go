package connect

import (
	"context"
	"errors"
	"maps"
	"time"

	"github.com/hashicorp/terraform-plugin-log/tflog"
	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"

	"github.com/lukasrynt/terraform-provider-kafka-connect/pkg/client"
)

const (
	keyName            = "name"
	keyConfig          = "config"
	keyConfigSensitive = "config_sensitive"

	defaultTimeout = time.Minute
)

func kafkaConnectorResource() *schema.Resource {
	return &schema.Resource{
		Description:   "Manages a Kafka Connect connector.",
		CreateContext: connectorCreate,
		ReadContext:   connectorRead,
		UpdateContext: connectorUpdate,
		DeleteContext: connectorDelete,
		Importer: &schema.ResourceImporter{
			StateContext: setNameFromID,
		},
		Timeouts: &schema.ResourceTimeout{
			Create: schema.DefaultTimeout(defaultTimeout),
			Read:   schema.DefaultTimeout(defaultTimeout),
			Update: schema.DefaultTimeout(defaultTimeout),
			Delete: schema.DefaultTimeout(defaultTimeout),
		},
		SchemaVersion: 1,
		StateUpgraders: []schema.StateUpgrader{{
			Version: 0,
			Type:    (&schema.Resource{Schema: connectorSchema()}).CoreConfigSchema().ImpliedType(),
			Upgrade: unsetEmptyConfigSensitive,
		}},
		Schema: connectorSchema(),
	}
}

func connectorSchema() map[string]*schema.Schema {
	return map[string]*schema.Schema{
		keyName: {
			Type:        schema.TypeString,
			Required:    true,
			ForceNew:    true,
			Description: "The name of the connector. Must match `config.name`.",
		},
		keyConfig: {
			Type:        schema.TypeMap,
			Elem:        &schema.Schema{Type: schema.TypeString},
			Required:    true,
			Description: "Connector configuration. Must contain `name`.",
		},
		keyConfigSensitive: {
			Type:        schema.TypeMap,
			Elem:        &schema.Schema{Type: schema.TypeString},
			Optional:    true,
			Sensitive:   true,
			Description: "Sensitive connector configuration, such as passwords. Masked in plan output.",
		},
	}
}

// unsetEmptyConfigSensitive drops the empty config_sensitive older versions stored for an unset value,
// which made OpenTofu warn about an invalid plan.
func unsetEmptyConfigSensitive(_ context.Context, state map[string]any, _ any) (map[string]any, error) {
	if m, ok := state[keyConfigSensitive].(map[string]any); ok && len(m) == 0 {
		delete(state, keyConfigSensitive)
	}
	return state, nil
}

func setNameFromID(ctx context.Context, d *schema.ResourceData, _ any) ([]*schema.ResourceData, error) {
	connectorName := d.Id()
	tflog.Info(ctx, "Importing connector", map[string]any{keyName: connectorName})
	if err := d.Set(keyName, connectorName); err != nil {
		return nil, err
	}

	return []*schema.ResourceData{d}, nil
}

func connectorCreate(ctx context.Context, d *schema.ResourceData, meta any) diag.Diagnostics {
	c := meta.(*client.Client)
	name := nameFromRD(d)

	conn := connectorFromRD(d)
	if err := validateConfigName(conn.Config, name); err != nil {
		return diag.FromErr(err)
	}

	err := c.CreateConnector(ctx, conn)
	if errors.Is(err, client.ErrAlreadyExists) {
		return diag.Errorf("%s; import it with `terraform import kafka-connect_connector.<name> %s`", err, name)
	}
	if err != nil {
		return diag.FromErr(err)
	}

	tflog.Info(ctx, "Created connector", map[string]any{keyName: name})
	d.SetId(name)
	return diag.FromErr(readConnector(ctx, d, c))
}

func connectorUpdate(ctx context.Context, d *schema.ResourceData, meta any) diag.Diagnostics {
	c := meta.(*client.Client)
	name := nameFromRD(d)

	conn := connectorFromRD(d)
	if err := validateConfigName(conn.Config, name); err != nil {
		return diag.FromErr(err)
	}

	tflog.Info(ctx, "Updating connector", map[string]any{keyName: name})
	if err := c.UpdateConnector(ctx, conn); err != nil {
		return diag.FromErr(err)
	}

	return diag.FromErr(readConnector(ctx, d, c))
}

func connectorDelete(ctx context.Context, d *schema.ResourceData, meta any) diag.Diagnostics {
	c := meta.(*client.Client)
	name := nameFromRD(d)

	tflog.Info(ctx, "Deleting connector", map[string]any{keyName: name})
	if err := c.DeleteConnector(ctx, name); err != nil {
		return diag.FromErr(err)
	}

	d.SetId("")
	return nil
}

func connectorRead(ctx context.Context, d *schema.ResourceData, meta any) diag.Diagnostics {
	err := readConnector(ctx, d, meta.(*client.Client))
	if errors.Is(err, client.ErrNotFound) {
		tflog.Warn(ctx, "Connector not found, removing it from state", map[string]any{keyName: nameFromRD(d)})
		d.SetId("")
		return nil
	}
	return diag.FromErr(err)
}

func readConnector(ctx context.Context, d *schema.ResourceData, c *client.Client) error {
	name := nameFromRD(d)
	tflog.Debug(ctx, "Reading connector", map[string]any{keyName: name})
	conn, err := c.GetConnector(ctx, name)
	if err != nil {
		return err
	}

	// Refresh only the keys config_sensitive already holds, an unset config_sensitive must stay unset.
	sensitive := mapFromRD(d, keyConfigSensitive)
	if len(sensitive) > 0 {
		if err := d.Set(keyConfigSensitive, selectKeys(conn.Config, sensitive)); err != nil {
			return err
		}
	}
	// Keep sensitive values out of the non-masked config.
	return d.Set(keyConfig, removeSecondKeysFromFirst(conn.Config, sensitive))
}

func validateConfigName(config map[string]any, name string) error {
	n, ok := config[keyName]
	if !ok {
		return errors.New("config.name is the mandatory field identical to the resource name")
	}
	if n != name {
		return errors.New("config.name must be identical to the resource name")
	}
	return nil
}

// connectorFromRD returns the connector sent to Kafka Connect, config includes sensitive values.
func connectorFromRD(d *schema.ResourceData) client.Connector {
	return client.Connector{
		Name:   nameFromRD(d),
		Config: combineMaps(mapFromRD(d, keyConfig), mapFromRD(d, keyConfigSensitive)),
	}
}

func nameFromRD(d *schema.ResourceData) string {
	return d.Get(keyName).(string)
}

func mapFromRD(d *schema.ResourceData, key string) map[string]any {
	return d.Get(key).(map[string]any)
}

func combineMaps(first map[string]any, second map[string]any) map[string]any {
	union := make(map[string]any)
	maps.Copy(union, first)
	maps.Copy(union, second)
	return union
}

func selectKeys(from map[string]any, keys map[string]any) map[string]any {
	selected := make(map[string]any, len(keys))
	for k := range keys {
		if v, ok := from[k]; ok {
			selected[k] = v
		}
	}
	return selected
}

func removeSecondKeysFromFirst(first map[string]any, second map[string]any) map[string]any {
	for k := range second {
		delete(first, k)
	}
	return first
}

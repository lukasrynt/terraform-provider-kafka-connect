package connect

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/hashicorp/terraform-plugin-framework-timeouts/resource/timeouts"
	"github.com/hashicorp/terraform-plugin-framework/diag"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/types"
	"github.com/hashicorp/terraform-plugin-log/tflog"

	"github.com/lukasrynt/terraform-provider-kafka-connect/pkg/client"
)

const (
	keyName = "name"

	defaultTimeout = time.Minute
)

var (
	_ resource.ResourceWithConfigure      = (*connectorResource)(nil)
	_ resource.ResourceWithImportState    = (*connectorResource)(nil)
	_ resource.ResourceWithUpgradeState   = (*connectorResource)(nil)
	_ resource.ResourceWithValidateConfig = (*connectorResource)(nil)
)

type connectorResource struct {
	client *client.Client
}

type connectorModel struct {
	ID              types.String   `tfsdk:"id"`
	Name            types.String   `tfsdk:"name"`
	Config          types.Map      `tfsdk:"config"`
	ConfigSensitive types.Map      `tfsdk:"config_sensitive"`
	Timeouts        timeouts.Value `tfsdk:"timeouts"`
}

func newConnectorResource() resource.Resource {
	return &connectorResource{}
}

func (r *connectorResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_connector"
}

func (r *connectorResource) Schema(ctx context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = connectorSchema(ctx)
}

func connectorSchema(ctx context.Context) schema.Schema {
	return schema.Schema{
		MarkdownDescription: "Manages a Kafka Connect connector.",
		Version:             1,
		Attributes: map[string]schema.Attribute{
			"id": schema.StringAttribute{
				MarkdownDescription: "The name of the connector.",
				Computed:            true,
				PlanModifiers:       []planmodifier.String{stringplanmodifier.UseStateForUnknown()},
			},
			keyName: schema.StringAttribute{
				MarkdownDescription: "The name of the connector. Must match `config.name`.",
				Required:            true,
				PlanModifiers:       []planmodifier.String{stringplanmodifier.RequiresReplace()},
			},
			"config": schema.MapAttribute{
				MarkdownDescription: "Connector configuration. Must contain `name`.",
				ElementType:         types.StringType,
				Required:            true,
			},
			"config_sensitive": schema.MapAttribute{
				MarkdownDescription: "Sensitive connector configuration, such as passwords. Masked in plan output.",
				ElementType:         types.StringType,
				Optional:            true,
				Sensitive:           true,
			},
		},
		Blocks: map[string]schema.Block{
			"timeouts": timeouts.BlockAll(ctx),
		},
	}
}

func (r *connectorResource) Configure(
	_ context.Context,
	req resource.ConfigureRequest,
	resp *resource.ConfigureResponse,
) {
	if req.ProviderData == nil {
		return
	}
	c, ok := req.ProviderData.(*client.Client)
	if !ok {
		resp.Diagnostics.AddError(
			"Unexpected provider data",
			fmt.Sprintf(
				"Expected *client.Client, got %T. Please report this issue to the provider developers.",
				req.ProviderData,
			),
		)
		return
	}
	r.client = c
}

func (r *connectorResource) ValidateConfig(
	ctx context.Context,
	req resource.ValidateConfigRequest,
	resp *resource.ValidateConfigResponse,
) {
	var m connectorModel
	resp.Diagnostics.Append(req.Config.Get(ctx, &m)...)
	if resp.Diagnostics.HasError() {
		return
	}
	validateNoNullElements(path.Root("config"), m.Config, &resp.Diagnostics)
	validateNoNullElements(path.Root("config_sensitive"), m.ConfigSensitive, &resp.Diagnostics)
	validateConfigName(m, &resp.Diagnostics)
}

func validateNoNullElements(p path.Path, m types.Map, diags *diag.Diagnostics) {
	for k, v := range m.Elements() {
		if v.IsNull() {
			diags.AddAttributeError(p.AtMapKey(k), "Null config value",
				"Kafka Connect config values cannot be null, remove the key instead.")
		}
	}
}

func validateConfigName(m connectorModel, diags *diag.Diagnostics) {
	if m.Name.IsUnknown() || m.Config.IsUnknown() {
		return
	}
	configName, ok := m.Config.Elements()[keyName]
	if !ok {
		diags.AddAttributeError(path.Root("config"), "Missing config.name",
			"config.name is the mandatory field identical to the resource name.")
		return
	}
	if configName.IsUnknown() || configName.IsNull() {
		return
	}
	if configName.(types.String).ValueString() != m.Name.ValueString() {
		diags.AddAttributeError(path.Root("config").AtMapKey(keyName), "Mismatched config.name",
			"config.name must be identical to the resource name.")
	}
}

// configured reports whether the provider has a client, it has none while its configuration is unknown.
func (r *connectorResource) configured(diags *diag.Diagnostics) bool {
	if r.client != nil {
		return true
	}
	diags.AddError("Unconfigured provider",
		"The provider configuration is unknown until apply, so Kafka Connect cannot be reached yet.")
	return false
}

func (r *connectorResource) ImportState(
	ctx context.Context,
	req resource.ImportStateRequest,
	resp *resource.ImportStateResponse,
) {
	tflog.Info(ctx, "Importing connector", map[string]any{keyName: req.ID})
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("id"), req.ID)...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root(keyName), req.ID)...)
}

func (r *connectorResource) UpgradeState(ctx context.Context) map[int64]resource.StateUpgrader {
	prior := connectorSchema(ctx)
	return map[int64]resource.StateUpgrader{
		0: {PriorSchema: &prior, StateUpgrader: unsetEmptyConfigSensitive},
	}
}

// unsetEmptyConfigSensitive drops the empty config_sensitive older versions stored for an unset value,
// which made OpenTofu warn about an invalid plan.
func unsetEmptyConfigSensitive(
	ctx context.Context,
	req resource.UpgradeStateRequest,
	resp *resource.UpgradeStateResponse,
) {
	var m connectorModel
	resp.Diagnostics.Append(req.State.Get(ctx, &m)...)
	if resp.Diagnostics.HasError() {
		return
	}
	if len(m.ConfigSensitive.Elements()) == 0 {
		m.ConfigSensitive = types.MapNull(types.StringType)
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, m)...)
}

func (r *connectorResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	if !r.configured(&resp.Diagnostics) {
		return
	}
	var plan connectorModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	timeout, diags := plan.Timeouts.Create(ctx, defaultTimeout)
	resp.Diagnostics.Append(diags...)
	conn, diags := plan.connector(ctx)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	err := r.client.CreateConnector(ctx, conn)
	if errors.Is(err, client.ErrAlreadyExists) {
		resp.Diagnostics.AddError("Connector already exists", fmt.Sprintf(
			"%s; import it with `terraform import kafka-connect_connector.<name> %s`", err, conn.Name))
		return
	}
	if err != nil {
		resp.Diagnostics.AddError("Creating connector failed", err.Error())
		return
	}

	tflog.Info(ctx, "Created connector", map[string]any{keyName: conn.Name})
	plan.ID = plan.Name
	resp.Diagnostics.Append(resp.State.Set(ctx, plan)...)
}

func (r *connectorResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	if r.client == nil {
		tflog.Warn(ctx, "Provider configuration is unknown until apply, keeping the prior state")
		return
	}
	var state connectorModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	timeout, diags := state.Timeouts.Read(ctx, defaultTimeout)
	resp.Diagnostics.Append(diags...)
	sensitive := map[string]string{}
	resp.Diagnostics.Append(state.ConfigSensitive.ElementsAs(ctx, &sensitive, false)...)
	if resp.Diagnostics.HasError() {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	name := state.Name.ValueString()
	tflog.Debug(ctx, "Reading connector", map[string]any{keyName: name})
	conn, err := r.client.GetConnector(ctx, name)
	if errors.Is(err, client.ErrNotFound) {
		tflog.Warn(ctx, "Connector not found, removing it from state", map[string]any{keyName: name})
		resp.State.RemoveResource(ctx)
		return
	}
	if err != nil {
		resp.Diagnostics.AddError("Reading connector failed", err.Error())
		return
	}

	// Keep sensitive values out of the non-masked config, refresh only the keys config_sensitive holds.
	config := make(map[string]string, len(conn.Config))
	refreshed := make(map[string]string, len(sensitive))
	for k, v := range conn.Config {
		if _, ok := sensitive[k]; ok {
			refreshed[k] = fmt.Sprint(v)
			continue
		}
		config[k] = fmt.Sprint(v)
	}
	state.Config, diags = types.MapValueFrom(ctx, types.StringType, config)
	resp.Diagnostics.Append(diags...)
	if !state.ConfigSensitive.IsNull() {
		state.ConfigSensitive, diags = types.MapValueFrom(ctx, types.StringType, refreshed)
		resp.Diagnostics.Append(diags...)
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, state)...)
}

func (r *connectorResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	if !r.configured(&resp.Diagnostics) {
		return
	}
	var plan connectorModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	timeout, diags := plan.Timeouts.Update(ctx, defaultTimeout)
	resp.Diagnostics.Append(diags...)
	conn, diags := plan.connector(ctx)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	tflog.Info(ctx, "Updating connector", map[string]any{keyName: conn.Name})
	if err := r.client.UpdateConnector(ctx, conn); err != nil {
		resp.Diagnostics.AddError("Updating connector failed", err.Error())
		return
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, plan)...)
}

func (r *connectorResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	if !r.configured(&resp.Diagnostics) {
		return
	}
	var state connectorModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	timeout, diags := state.Timeouts.Delete(ctx, defaultTimeout)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	name := state.Name.ValueString()
	tflog.Info(ctx, "Deleting connector", map[string]any{keyName: name})
	if err := r.client.DeleteConnector(ctx, name); err != nil {
		resp.Diagnostics.AddError("Deleting connector failed", err.Error())
	}
}

// connector returns the connector sent to Kafka Connect, config includes sensitive values.
func (m connectorModel) connector(ctx context.Context) (client.Connector, diag.Diagnostics) {
	config := map[string]string{}
	sensitive := map[string]string{}
	diags := m.Config.ElementsAs(ctx, &config, false)
	diags.Append(m.ConfigSensitive.ElementsAs(ctx, &sensitive, false)...)
	maps.Copy(config, sensitive)

	conn := client.Connector{Name: m.Name.ValueString(), Config: make(map[string]any, len(config))}
	for k, v := range config {
		conn.Config[k] = v
	}
	return conn, diags
}

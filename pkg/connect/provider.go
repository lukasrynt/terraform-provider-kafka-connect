package connect

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"os"
	"strconv"
	"strings"

	"github.com/hashicorp/terraform-plugin-framework/datasource"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/provider"
	"github.com/hashicorp/terraform-plugin-framework/provider/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/types"
	"github.com/hashicorp/terraform-plugin-log/tflog"

	"github.com/lukasrynt/terraform-provider-kafka-connect/pkg/client"
)

var _ provider.Provider = (*kafkaConnectProvider)(nil)

type kafkaConnectProvider struct {
	version string
}

type providerModel struct {
	URL               types.String `tfsdk:"url"`
	BasicAuthUsername types.String `tfsdk:"basic_auth_username"`
	BasicAuthPassword types.String `tfsdk:"basic_auth_password"`
	TLSRootCAFile     types.String `tfsdk:"tls_root_ca_file"`
	TLSAuthCrt        types.String `tfsdk:"tls_auth_crt"`
	TLSAuthKey        types.String `tfsdk:"tls_auth_key"`
	TLSAuthIsInsecure types.Bool   `tfsdk:"tls_auth_is_insecure"`
	Headers           types.Map    `tfsdk:"headers"`
}

func New(version string) func() provider.Provider {
	return func() provider.Provider {
		return &kafkaConnectProvider{version: version}
	}
}

func (p *kafkaConnectProvider) Metadata(
	_ context.Context,
	_ provider.MetadataRequest,
	resp *provider.MetadataResponse,
) {
	resp.TypeName = "kafka-connect"
	resp.Version = p.version
}

func (p *kafkaConnectProvider) Schema(_ context.Context, _ provider.SchemaRequest, resp *provider.SchemaResponse) {
	resp.Schema = schema.Schema{
		Attributes: map[string]schema.Attribute{
			"url": schema.StringAttribute{
				MarkdownDescription: "Kafka Connect base URL without `/connectors`, e.g. `http://localhost:8083`. " +
					"Required, can be set with `KAFKA_CONNECT_URL`.",
				Optional: true,
			},
			"basic_auth_username": schema.StringAttribute{
				MarkdownDescription: "Basic auth username. Can be set with `KAFKA_CONNECT_BASIC_AUTH_USERNAME`.",
				Optional:            true,
			},
			"basic_auth_password": schema.StringAttribute{
				MarkdownDescription: "Basic auth password. Can be set with `KAFKA_CONNECT_BASIC_AUTH_PASSWORD`.",
				Optional:            true,
				Sensitive:           true,
			},
			"tls_root_ca_file": schema.StringAttribute{
				MarkdownDescription: "Path to the PEM root CAs to verify the server. " +
					"Can be set with `KAFKA_CONNECT_TLS_ROOT_CA_FILE`.",
				Optional: true,
			},
			"tls_auth_crt": schema.StringAttribute{
				MarkdownDescription: "Path to the PEM client certificate for TLS auth. " +
					"Can be set with `KAFKA_CONNECT_TLS_AUTH_CRT`.",
				Optional: true,
			},
			"tls_auth_key": schema.StringAttribute{
				MarkdownDescription: "Path to the PEM client key for TLS auth. Can be set with `KAFKA_CONNECT_TLS_AUTH_KEY`.",
				Optional:            true,
			},
			"tls_auth_is_insecure": schema.BoolAttribute{
				MarkdownDescription: "Skip verification of the server certificate. " +
					"Can be set with `KAFKA_CONNECT_TLS_IS_INSECURE`.",
				Optional: true,
			},
			"headers": schema.MapAttribute{
				MarkdownDescription: "Additional HTTP headers sent with every request.",
				ElementType:         types.StringType,
				Optional:            true,
			},
		},
	}
}

func (p *kafkaConnectProvider) Configure(
	ctx context.Context,
	req provider.ConfigureRequest,
	resp *provider.ConfigureResponse,
) {
	if !req.Config.Raw.IsFullyKnown() {
		tflog.Warn(ctx, "Provider configuration is unknown until apply, Kafka Connect is not reachable during plan")
		return
	}

	var m providerModel
	resp.Diagnostics.Append(req.Config.Get(ctx, &m)...)
	if resp.Diagnostics.HasError() {
		return
	}

	u := stringOrEnv(m.URL, "KAFKA_CONNECT_URL")
	if err := validateURL(u); err != nil {
		resp.Diagnostics.AddAttributeError(path.Root("url"), "Invalid Kafka Connect URL", err.Error())
	}
	var custom map[string]string
	resp.Diagnostics.Append(m.Headers.ElementsAs(ctx, &custom, false)...)
	headers := map[string]string{
		"User-Agent": fmt.Sprintf("Terraform/%s terraform-provider-kafka-connect/%s", req.TerraformVersion, p.version),
	}
	maps.Copy(headers, custom)
	cfg, err := m.clientConfig(u, headers)
	if err != nil {
		resp.Diagnostics.AddError("Invalid provider configuration", err.Error())
	}
	if resp.Diagnostics.HasError() {
		return
	}

	tflog.Info(ctx, "Initializing Kafka Connect client", map[string]any{
		"url":          cfg.URL,
		"tls_insecure": cfg.TLS.InsecureSkipVerify,
	})
	resp.ResourceData = client.New(cfg)
}

func (p *kafkaConnectProvider) Resources(context.Context) []func() resource.Resource {
	return []func() resource.Resource{newConnectorResource}
}

func (p *kafkaConnectProvider) DataSources(context.Context) []func() datasource.DataSource {
	return nil
}

func (m providerModel) clientConfig(u string, headers map[string]string) (client.Config, error) {
	insecure, err := boolOrEnv(m.TLSAuthIsInsecure, "KAFKA_CONNECT_TLS_IS_INSECURE")
	if err != nil {
		return client.Config{}, err
	}
	tlsConfig, err := newTLSConfig(
		stringOrEnv(m.TLSRootCAFile, "KAFKA_CONNECT_TLS_ROOT_CA_FILE"),
		stringOrEnv(m.TLSAuthCrt, "KAFKA_CONNECT_TLS_AUTH_CRT"),
		stringOrEnv(m.TLSAuthKey, "KAFKA_CONNECT_TLS_AUTH_KEY"),
		insecure,
	)
	if err != nil {
		return client.Config{}, err
	}

	cfg := client.Config{URL: u, Headers: headers, TLS: tlsConfig}
	user := stringOrEnv(m.BasicAuthUsername, "KAFKA_CONNECT_BASIC_AUTH_USERNAME")
	pass := stringOrEnv(m.BasicAuthPassword, "KAFKA_CONNECT_BASIC_AUTH_PASSWORD")
	if user != "" && pass != "" {
		cfg.Username, cfg.Password = user, pass
	}
	return cfg, nil
}

func stringOrEnv(v types.String, env string) string {
	if v.IsNull() {
		return os.Getenv(env)
	}
	return v.ValueString()
}

func boolOrEnv(v types.Bool, env string) (bool, error) {
	if !v.IsNull() {
		return v.ValueBool(), nil
	}
	raw := os.Getenv(env)
	if raw == "" {
		return false, nil
	}
	b, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("%s: %w", env, err)
	}
	return b, nil
}

func validateURL(raw string) error {
	if raw == "" {
		return errors.New("url is required, set it in the provider or with KAFKA_CONNECT_URL")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("url %q is not a valid URL: %w", raw, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("url %q must use http or https", raw)
	}
	if u.Host == "" {
		return fmt.Errorf("url %q has no host", raw)
	}
	if strings.HasSuffix(strings.TrimSuffix(u.Path, "/"), "/connectors") {
		return fmt.Errorf("url %q must be the base URL of Kafka Connect, without /connectors", raw)
	}
	return nil
}

func newTLSConfig(caFile, crt, key string, insecure bool) (*tls.Config, error) {
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		//nolint:gosec // Skipping verification is an explicit opt-in of the provider user.
		InsecureSkipVerify: insecure,
	}

	if caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("reading TLS root CA file: %w", err)
		}
		cfg.RootCAs = x509.NewCertPool()
		if !cfg.RootCAs.AppendCertsFromPEM(pem) {
			return nil, errors.New("no certificates found in TLS root CA file")
		}
	}

	if crt == "" || key == "" {
		return cfg, nil
	}
	cert, err := tls.LoadX509KeyPair(crt, key)
	if err != nil {
		return nil, fmt.Errorf("loading TLS client key pair: %w", err)
	}
	cfg.Certificates = []tls.Certificate{cert}
	return cfg, nil
}

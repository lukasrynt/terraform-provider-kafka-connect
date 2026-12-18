package connect

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"

	"github.com/hashicorp/go-cty/cty"
	"github.com/hashicorp/terraform-plugin-log/tflog"
	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"

	"github.com/lukasrynt/terraform-provider-kafka-connect/pkg/client"
)

func Provider(version string) *schema.Provider {
	p := &schema.Provider{
		Schema: map[string]*schema.Schema{
			"url": {
				Description: "Kafka Connect base URL without `/connectors`, e.g. `http://localhost:8083`. " +
					"Can be set with `KAFKA_CONNECT_URL`.",
				Type:             schema.TypeString,
				Required:         true,
				DefaultFunc:      schema.EnvDefaultFunc("KAFKA_CONNECT_URL", nil),
				ValidateDiagFunc: validateURL,
			},
			"basic_auth_username": {
				Description: "Basic auth username. Can be set with `KAFKA_CONNECT_BASIC_AUTH_USERNAME`.",
				Type:        schema.TypeString,
				Optional:    true,
				DefaultFunc: schema.EnvDefaultFunc("KAFKA_CONNECT_BASIC_AUTH_USERNAME", ""),
			},
			"basic_auth_password": {
				Description: "Basic auth password. Can be set with `KAFKA_CONNECT_BASIC_AUTH_PASSWORD`.",
				Sensitive:   true,
				Type:        schema.TypeString,
				Optional:    true,
				DefaultFunc: schema.EnvDefaultFunc("KAFKA_CONNECT_BASIC_AUTH_PASSWORD", ""),
			},
			"tls_root_ca_file": {
				Description: "Path to the PEM root CAs to verify the server. Can be set with `KAFKA_CONNECT_TLS_ROOT_CA_FILE`.",
				Type:        schema.TypeString,
				Optional:    true,
				DefaultFunc: schema.EnvDefaultFunc("KAFKA_CONNECT_TLS_ROOT_CA_FILE", ""),
			},
			"tls_auth_crt": {
				Description: "Path to the PEM client certificate for TLS auth. Can be set with `KAFKA_CONNECT_TLS_AUTH_CRT`.",
				Type:        schema.TypeString,
				Optional:    true,
				DefaultFunc: schema.EnvDefaultFunc("KAFKA_CONNECT_TLS_AUTH_CRT", ""),
			},
			"tls_auth_key": {
				Description: "Path to the PEM client key for TLS auth. Can be set with `KAFKA_CONNECT_TLS_AUTH_KEY`.",
				Type:        schema.TypeString,
				Optional:    true,
				DefaultFunc: schema.EnvDefaultFunc("KAFKA_CONNECT_TLS_AUTH_KEY", ""),
			},
			"tls_auth_is_insecure": {
				Description: "Skip verification of the server certificate. Can be set with `KAFKA_CONNECT_TLS_IS_INSECURE`.",
				Type:        schema.TypeBool,
				Optional:    true,
				DefaultFunc: schema.EnvDefaultFunc("KAFKA_CONNECT_TLS_IS_INSECURE", false),
			},
			"headers": {
				Type: schema.TypeMap,
				Elem: &schema.Schema{
					Type: schema.TypeString,
				},
				Optional:    true,
				Description: "Additional HTTP headers sent with every request.",
				// No DefaultFunc here to read from the env on account of this issue:
				// https://github.com/hashicorp/terraform-plugin-sdk/issues/142
			},
		},
		ResourcesMap: map[string]*schema.Resource{
			"kafka-connect_connector": kafkaConnectorResource(),
		},
	}
	p.ConfigureContextFunc = func(ctx context.Context, d *schema.ResourceData) (any, diag.Diagnostics) {
		return providerConfigure(ctx, d, p.UserAgent("terraform-provider-kafka-connect", version))
	}
	return p
}

func validateURL(v any, _ cty.Path) diag.Diagnostics {
	raw := v.(string)
	u, err := url.Parse(raw)
	if err != nil {
		return diag.Errorf("url %q is not a valid URL: %s", raw, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return diag.Errorf("url %q must use http or https", raw)
	}
	if u.Host == "" {
		return diag.Errorf("url %q has no host", raw)
	}
	if strings.HasSuffix(strings.TrimSuffix(u.Path, "/"), "/connectors") {
		return diag.Errorf("url %q must be the base URL of Kafka Connect, without /connectors", raw)
	}
	return nil
}

func providerConfigure(ctx context.Context, d *schema.ResourceData, userAgent string) (any, diag.Diagnostics) {
	tlsConfig, err := newTLSConfig(d)
	if err != nil {
		return nil, diag.FromErr(err)
	}

	cfg := client.Config{
		URL:     d.Get("url").(string),
		Headers: map[string]string{"User-Agent": userAgent},
		TLS:     tlsConfig,
	}
	user := d.Get("basic_auth_username").(string)
	pass := d.Get("basic_auth_password").(string)
	if user != "" && pass != "" {
		cfg.Username, cfg.Password = user, pass
	}
	for k, v := range d.Get("headers").(map[string]any) {
		cfg.Headers[k] = v.(string)
	}

	tflog.Info(ctx, "Initializing Kafka Connect client", map[string]any{
		"url":          cfg.URL,
		"tls_insecure": tlsConfig.InsecureSkipVerify,
	})
	return client.New(cfg), nil
}

func newTLSConfig(d *schema.ResourceData) (*tls.Config, error) {
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		//nolint:gosec // Skipping verification is an explicit opt-in of the provider user.
		InsecureSkipVerify: d.Get("tls_auth_is_insecure").(bool),
	}

	if caFile := d.Get("tls_root_ca_file").(string); caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("reading TLS root CA file: %w", err)
		}
		cfg.RootCAs = x509.NewCertPool()
		if !cfg.RootCAs.AppendCertsFromPEM(pem) {
			return nil, errors.New("no certificates found in TLS root CA file")
		}
	}

	crt := d.Get("tls_auth_crt").(string)
	key := d.Get("tls_auth_key").(string)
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

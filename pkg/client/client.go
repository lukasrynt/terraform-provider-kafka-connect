package client

import (
	"context"
	"crypto/tls"
	"net/http"
	"time"

	"github.com/go-resty/resty/v2"
	"github.com/hashicorp/terraform-plugin-log/tflog"
)

const (
	retryCount       = 60
	retryWaitTime    = 250 * time.Millisecond
	retryMaxWaitTime = 5 * time.Second
	contentTypeJSON  = "application/json"
)

type Config struct {
	URL      string
	Username string
	Password string
	Headers  map[string]string
	TLS      *tls.Config
}

type Client struct {
	httpClient *resty.Client
}

// New returns a client that retries rebalance conflicts (409) with exponential backoff
// until the retries run out or the request context is done. Requests have no timeout of
// their own, the context bounds them.
func New(cfg Config) *Client {
	httpClient := resty.New().
		SetBaseURL(cfg.URL).
		SetTLSClientConfig(cfg.TLS).
		SetHeader("Accept", contentTypeJSON).
		SetHeaders(cfg.Headers).
		SetRetryCount(retryCount).
		SetRetryWaitTime(retryWaitTime).
		SetRetryMaxWaitTime(retryMaxWaitTime).
		AddRetryCondition(isRebalance).
		AddRetryHook(logRetry)
	if cfg.Username != "" {
		httpClient.SetBasicAuth(cfg.Username, cfg.Password)
	}
	return &Client{httpClient: httpClient}
}

func (c *Client) request(ctx context.Context) *resty.Request {
	return c.httpClient.R().SetContext(ctx).ForceContentType(contentTypeJSON)
}

func isRebalance(resp *resty.Response, _ error) bool {
	return resp != nil && resp.StatusCode() == http.StatusConflict && !isAlreadyExists(resp)
}

func logRetry(resp *resty.Response, err error) {
	if resp == nil {
		return
	}
	tflog.Info(resp.Request.Context(), "Kafka Connect not ready, retrying", map[string]any{
		"method":      resp.Request.Method,
		"url":         resp.Request.URL,
		"status_code": resp.StatusCode(),
		"error":       err,
	})
}

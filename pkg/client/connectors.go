package client

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"

	"github.com/go-resty/resty/v2"
)

type Connector struct {
	Name   string         `json:"name"`
	Config map[string]any `json:"config"`
}

func (c *Client) GetConnector(ctx context.Context, name string) (Connector, error) {
	var conn Connector
	resp, err := c.request(ctx).SetResult(&conn).Get(connectorPath(name))
	if err != nil {
		return Connector{}, err
	}
	return conn, statusError(resp, http.StatusOK)
}

// CreateConnector creates the connector and waits until Kafka Connect serves it.
// An existing connector with the same config is accepted, it is most likely the result
// of an earlier create that timed out on the client side.
func (c *Client) CreateConnector(ctx context.Context, conn Connector) error {
	resp, err := c.request(ctx).SetBody(conn).Post("/connectors")
	if err != nil {
		return err
	}
	if isAlreadyExists(resp) {
		return c.adoptExisting(ctx, conn)
	}
	if err := statusError(resp, http.StatusCreated); err != nil {
		return err
	}
	return c.waitFor(ctx, conn.Name, func(r *resty.Response) bool {
		return r.StatusCode() == http.StatusOK
	})
}

// UpdateConnector updates the connector config and waits until Kafka Connect serves it.
func (c *Client) UpdateConnector(ctx context.Context, conn Connector) error {
	resp, err := c.request(ctx).SetBody(conn.Config).Put(connectorPath(conn.Name) + "/config")
	if err != nil {
		return err
	}
	if err := statusError(resp, http.StatusOK, http.StatusCreated); err != nil {
		return err
	}
	return c.waitFor(ctx, conn.Name, func(r *resty.Response) bool {
		var remote Connector
		return r.StatusCode() == http.StatusOK &&
			json.Unmarshal(r.Body(), &remote) == nil &&
			configApplied(remote.Config, conn.Config)
	})
}

// DeleteConnector deletes the connector and waits until Kafka Connect no longer serves it.
// Deleting a missing connector succeeds.
func (c *Client) DeleteConnector(ctx context.Context, name string) error {
	resp, err := c.request(ctx).Delete(connectorPath(name))
	if err != nil {
		return err
	}
	if err := statusError(resp, http.StatusNoContent, http.StatusNotFound); err != nil {
		return err
	}
	return c.waitFor(ctx, name, func(r *resty.Response) bool {
		return r.StatusCode() == http.StatusNotFound
	})
}

func (c *Client) adoptExisting(ctx context.Context, conn Connector) error {
	existing, err := c.GetConnector(ctx, conn.Name)
	if err != nil {
		return err
	}
	if !configApplied(existing.Config, conn.Config) {
		return fmt.Errorf("connector %s: %w", conn.Name, ErrAlreadyExists)
	}
	return nil
}

// waitFor polls the connector with the client backoff until done reports true.
// Writes in Kafka Connect are asynchronous across workers.
func (c *Client) waitFor(ctx context.Context, name string, done func(*resty.Response) bool) error {
	resp, err := c.request(ctx).
		AddRetryCondition(func(r *resty.Response, err error) bool {
			return err == nil && !done(r)
		}).
		Get(connectorPath(name))
	if err != nil {
		return err
	}
	if !done(resp) {
		return fmt.Errorf("connector %s: %w", name, ErrNotReady)
	}
	return nil
}

// configApplied compares values as strings, Kafka Connect returns every value as a string.
func configApplied(remote, desired map[string]any) bool {
	if len(remote) != len(desired) {
		return false
	}
	for k, v := range desired {
		remoteValue, ok := remote[k]
		if !ok || fmt.Sprint(remoteValue) != fmt.Sprint(v) {
			return false
		}
	}
	return true
}

func connectorPath(name string) string {
	return "/connectors/" + url.PathEscape(name)
}

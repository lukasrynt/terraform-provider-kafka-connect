package client_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lukasrynt/terraform-provider-kafka-connect/pkg/client"
)

func TestGetConnector(t *testing.T) {
	t.Parallel()

	t.Run("decodes response", func(t *testing.T) {
		t.Parallel()

		c := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			assertRequest(t, r, http.MethodGet, "/connectors/my sink")
			_, _ = w.Write([]byte(`{"name":"my sink","config":{"tasks.max":"1"},"tasks":[]}`))
		})

		conn, err := c.GetConnector(t.Context(), "my sink")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if conn.Name != "my sink" || conn.Config["tasks.max"] != "1" {
			t.Errorf("unexpected connector: %+v", conn)
		}
	})

	t.Run("maps not found to ErrNotFound", func(t *testing.T) {
		t.Parallel()

		c := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
			writeNotFound(w)
		})

		_, err := c.GetConnector(t.Context(), "missing")
		if !errors.Is(err, client.ErrNotFound) {
			t.Errorf("expected ErrNotFound, got: %v", err)
		}
	})

	t.Run("maps proxy 404 to APIError", func(t *testing.T) {
		t.Parallel()

		// Answer like a gateway that does not know the path
		c := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`<html>404 Not Found</html>`))
		})

		_, err := c.GetConnector(t.Context(), "sink")
		apiErr, ok := errors.AsType[*client.APIError](err)
		if !ok || apiErr.StatusCode != http.StatusNotFound {
			t.Errorf("expected 404 APIError, got: %v", err)
		}
	})

	t.Run("maps error response to APIError", func(t *testing.T) {
		t.Parallel()

		c := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error_code":500,"message":"boom"}`))
		})

		_, err := c.GetConnector(t.Context(), "sink")
		apiErr, ok := errors.AsType[*client.APIError](err)
		if !ok {
			t.Fatalf("expected APIError, got: %v", err)
		}
		if apiErr.StatusCode != http.StatusInternalServerError || apiErr.Message != "boom" {
			t.Errorf("unexpected APIError: %+v", apiErr)
		}
	})

	t.Run("retries rebalance conflicts", func(t *testing.T) {
		t.Parallel()

		// Conflict twice, then succeed
		var calls atomic.Int32
		c := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
			if calls.Add(1) < 3 {
				writeRebalance(w)
				return
			}
			_, _ = w.Write([]byte(`{"name":"sink","config":{}}`))
		})

		if _, err := c.GetConnector(t.Context(), "sink"); err != nil {
			t.Errorf("unexpected error: %v", err)
		}
		if calls.Load() != 3 {
			t.Errorf("expected 3 calls, got %d", calls.Load())
		}
	})

	t.Run("context bounds a slow request", func(t *testing.T) {
		t.Parallel()

		// Hang until the client gives up
		c := newTestClient(t, func(_ http.ResponseWriter, r *http.Request) {
			<-r.Context().Done()
		})

		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		defer cancel()
		start := time.Now()
		_, err := c.GetConnector(ctx, "sink")

		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("expected deadline exceeded, got: %v", err)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Errorf("expected return around 200ms, got %v", elapsed)
		}
	})

	t.Run("stops retrying when context is done", func(t *testing.T) {
		t.Parallel()

		c := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
			writeRebalance(w)
		})

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		_, err := c.GetConnector(ctx, "sink")

		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("expected deadline exceeded, got: %v", err)
		}
		// Allow margin for the request in flight
		if elapsed := time.Since(start); elapsed > 1500*time.Millisecond {
			t.Errorf("expected return around 1s, got %v", elapsed)
		}
	})
}

func TestCreateConnector(t *testing.T) {
	t.Parallel()

	t.Run("sends connector with auth and headers", func(t *testing.T) {
		t.Parallel()

		c := client.New(client.Config{
			URL:      newTestServer(t, assertCreateRequest(t)),
			Username: "user",
			Password: "pass",
			Headers:  map[string]string{"X-Team": "logging"},
		})

		err := c.CreateConnector(t.Context(), client.Connector{Name: "sink", Config: map[string]any{"name": "sink"}})
		if err != nil {
			t.Errorf("unexpected error: %v", err)
		}
	})

	t.Run("waits until connector is served", func(t *testing.T) {
		t.Parallel()

		// Serve 404 on the first read after create
		var gets atomic.Int32
		c := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost {
				w.WriteHeader(http.StatusCreated)
				return
			}
			if gets.Add(1) == 1 {
				writeNotFound(w)
				return
			}
			_, _ = w.Write([]byte(`{"name":"sink","config":{}}`))
		})

		if err := c.CreateConnector(t.Context(), client.Connector{Name: "sink"}); err != nil {
			t.Errorf("unexpected error: %v", err)
		}
		if gets.Load() != 2 {
			t.Errorf("expected 2 reads, got %d", gets.Load())
		}
	})

	t.Run("adopts existing connector with same config", func(t *testing.T) {
		t.Parallel()

		// Simulate an earlier create that went through
		var posts atomic.Int32
		c := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost {
				posts.Add(1)
				writeAlreadyExists(w)
				return
			}
			_, _ = w.Write([]byte(`{"name":"sink","config":{"name":"sink","tasks.max":"1"}}`))
		})

		err := c.CreateConnector(t.Context(), client.Connector{
			Name:   "sink",
			Config: map[string]any{"name": "sink", "tasks.max": 1},
		})
		if err != nil {
			t.Errorf("unexpected error: %v", err)
		}
		if posts.Load() != 1 {
			t.Errorf("expected 1 create, got %d", posts.Load())
		}
	})

	t.Run("fails on existing connector with different config", func(t *testing.T) {
		t.Parallel()

		var posts atomic.Int32
		c := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost {
				posts.Add(1)
				writeAlreadyExists(w)
				return
			}
			_, _ = w.Write([]byte(`{"name":"sink","config":{"name":"sink","tasks.max":"3"}}`))
		})

		err := c.CreateConnector(t.Context(), client.Connector{
			Name:   "sink",
			Config: map[string]any{"name": "sink", "tasks.max": "1"},
		})
		if !errors.Is(err, client.ErrAlreadyExists) {
			t.Errorf("expected ErrAlreadyExists, got: %v", err)
		}
		if posts.Load() != 1 {
			t.Errorf("expected 1 create, got %d", posts.Load())
		}
	})

	t.Run("retries rebalance conflicts", func(t *testing.T) {
		t.Parallel()

		// Conflict on the first create only
		var posts atomic.Int32
		c := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost {
				_, _ = w.Write([]byte(`{"name":"sink","config":{}}`))
				return
			}
			if posts.Add(1) == 1 {
				writeRebalance(w)
				return
			}
			w.WriteHeader(http.StatusCreated)
		})

		if err := c.CreateConnector(t.Context(), client.Connector{Name: "sink"}); err != nil {
			t.Errorf("unexpected error: %v", err)
		}
		if posts.Load() != 2 {
			t.Errorf("expected 2 creates, got %d", posts.Load())
		}
	})
}

func TestUpdateConnector(t *testing.T) {
	t.Parallel()

	t.Run("waits until config is served", func(t *testing.T) {
		t.Parallel()

		// Serve the old config on the first read after update
		var gets atomic.Int32
		c := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut {
				assertRequest(t, r, http.MethodPut, "/connectors/sink/config")
				return
			}
			if gets.Add(1) == 1 {
				_, _ = w.Write([]byte(`{"name":"sink","config":{"tasks.max":"1","old":"x"}}`))
				return
			}
			_, _ = w.Write([]byte(`{"name":"sink","config":{"tasks.max":"2"}}`))
		})

		err := c.UpdateConnector(t.Context(), client.Connector{Name: "sink", Config: map[string]any{"tasks.max": 2}})
		if err != nil {
			t.Errorf("unexpected error: %v", err)
		}
		if gets.Load() != 2 {
			t.Errorf("expected 2 reads, got %d", gets.Load())
		}
	})
}

func TestDeleteConnector(t *testing.T) {
	t.Parallel()

	t.Run("waits until connector is gone", func(t *testing.T) {
		t.Parallel()

		// Serve the connector on the first read after delete
		var gets atomic.Int32
		c := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodDelete {
				assertRequest(t, r, http.MethodDelete, "/connectors/sink")
				w.WriteHeader(http.StatusNoContent)
				return
			}
			if gets.Add(1) == 1 {
				_, _ = w.Write([]byte(`{"name":"sink","config":{}}`))
				return
			}
			writeNotFound(w)
		})

		if err := c.DeleteConnector(t.Context(), "sink"); err != nil {
			t.Errorf("unexpected error: %v", err)
		}
		if gets.Load() != 2 {
			t.Errorf("expected 2 reads, got %d", gets.Load())
		}
	})

	t.Run("fails on proxy 404", func(t *testing.T) {
		t.Parallel()

		c := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNotFound)
		})

		err := c.DeleteConnector(t.Context(), "sink")
		if _, ok := errors.AsType[*client.APIError](err); !ok {
			t.Errorf("expected APIError, got: %v", err)
		}
	})

	t.Run("succeeds for missing connector", func(t *testing.T) {
		t.Parallel()

		c := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
			writeNotFound(w)
		})

		if err := c.DeleteConnector(t.Context(), "missing"); err != nil {
			t.Errorf("unexpected error: %v", err)
		}
	})
}

func assertCreateRequest(t *testing.T) http.HandlerFunc {
	t.Helper()

	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(`{"name":"sink","config":{"name":"sink"}}`))
			return
		}

		assertRequest(t, r, http.MethodPost, "/connectors")
		user, pass, ok := r.BasicAuth()
		if !ok || user != "user" || pass != "pass" {
			t.Errorf("unexpected basic auth %q %q", user, pass)
		}
		if r.Header.Get("X-Team") != "logging" {
			t.Error("missing custom header")
		}
		var conn client.Connector
		if err := json.NewDecoder(r.Body).Decode(&conn); err != nil || conn.Name != "sink" {
			t.Errorf("unexpected body %+v: %v", conn, err)
		}
		w.WriteHeader(http.StatusCreated)
	}
}

func assertRequest(t *testing.T, r *http.Request, method, path string) {
	t.Helper()

	if r.Method != method || r.URL.Path != path {
		t.Errorf("expected %s %s, got %s %s", method, path, r.Method, r.URL.Path)
	}
}

func writeRebalance(w http.ResponseWriter) {
	w.WriteHeader(http.StatusConflict)
	_, _ = w.Write([]byte(`{"error_code":409,"message":"rebalance is expected"}`))
}

func writeNotFound(w http.ResponseWriter) {
	w.WriteHeader(http.StatusNotFound)
	_, _ = w.Write([]byte(`{"error_code":404,"message":"Connector sink not found"}`))
}

func writeAlreadyExists(w http.ResponseWriter) {
	w.WriteHeader(http.StatusConflict)
	_, _ = w.Write([]byte(`{"error_code":409,"message":"Connector sink already exists"}`))
}

func newTestClient(t *testing.T, handler http.HandlerFunc) *client.Client {
	t.Helper()

	return client.New(client.Config{URL: newTestServer(t, handler)})
}

func newTestServer(t *testing.T, handler http.HandlerFunc) string {
	t.Helper()

	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return srv.URL
}

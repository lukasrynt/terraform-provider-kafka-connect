package client

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/go-resty/resty/v2"
)

var (
	ErrNotFound      = errors.New("connector not found")
	ErrNotReady      = errors.New("change not visible in Kafka Connect")
	ErrAlreadyExists = errors.New("connector already exists with a different config")
)

type APIError struct {
	StatusCode int
	Message    string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("kafka connect returned %d: %s", e.StatusCode, e.Message)
}

func statusError(resp *resty.Response, expected ...int) error {
	if slices.Contains(expected, resp.StatusCode()) {
		return nil
	}
	if isNotFound(resp) {
		return ErrNotFound
	}

	var payload struct {
		Message string `json:"message"`
	}
	if json.Unmarshal(resp.Body(), &payload) != nil || payload.Message == "" {
		payload.Message = resp.String()
	}
	return &APIError{StatusCode: resp.StatusCode(), Message: payload.Message}
}

// isNotFound only trusts Kafka Connect's own JSON error, a 404 from a proxy in front
// of Kafka Connect must not be mistaken for a deleted connector.
func isNotFound(resp *resty.Response) bool {
	var payload struct {
		ErrorCode int `json:"error_code"`
	}
	return resp.StatusCode() == http.StatusNotFound &&
		json.Unmarshal(resp.Body(), &payload) == nil &&
		payload.ErrorCode == http.StatusNotFound
}

func isAlreadyExists(resp *resty.Response) bool {
	return resp.StatusCode() == http.StatusConflict && strings.Contains(resp.String(), "already exists")
}

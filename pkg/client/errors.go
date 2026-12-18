package client

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"

	"github.com/go-resty/resty/v2"
)

var (
	ErrNotFound = errors.New("connector not found")
	ErrNotReady = errors.New("change not visible in Kafka Connect")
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
	if resp.StatusCode() == http.StatusNotFound {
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

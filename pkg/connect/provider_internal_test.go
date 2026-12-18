package connect

import "testing"

func TestValidateURL(t *testing.T) {
	t.Parallel()

	tests := []struct {
		url   string
		valid bool
	}{
		{url: "http://localhost:8083", valid: true},
		{url: "https://connect.example.com/", valid: true},
		{url: "https://example.com/kafka-connect", valid: true},
		{url: "", valid: false},
		{url: "localhost:8083", valid: false},
		{url: "ftp://localhost:8083", valid: false},
		{url: "http://", valid: false},
		{url: "http://localhost:8083/connectors", valid: false},
		{url: "http://localhost:8083/connectors/", valid: false},
		{url: "http://%zz", valid: false},
	}
	for _, tt := range tests {
		t.Run(tt.url, func(t *testing.T) {
			t.Parallel()

			err := validateURL(tt.url)
			if (err == nil) != tt.valid {
				t.Errorf("expected valid=%t, got %v", tt.valid, err)
			}
		})
	}
}

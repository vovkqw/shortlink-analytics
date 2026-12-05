package api

import (
	"strings"
	"testing"
	"time"
)

func TestValidateCreateLink(t *testing.T) {
	now := time.Now().UTC()
	future := now.Add(24 * time.Hour)
	past := now.Add(-time.Hour)
	tooFar := now.AddDate(6, 0, 0)
	longURL := "https://example.com/" + strings.Repeat("a", 2048)

	tests := []struct {
		name    string
		request CreateLinkRequest
		wantErr string
	}{
		{
			name:    "minimal valid URL",
			request: CreateLinkRequest{URL: "https://example.com"},
		},
		{
			name:    "valid with future expires_at",
			request: CreateLinkRequest{URL: "https://example.com/path", ExpiresAt: &future},
		},
		{
			name:    "valid with custom_code",
			request: CreateLinkRequest{URL: "https://example.com/path", CustomCode: "Abc12"},
		},
		{
			name:    "empty URL",
			request: CreateLinkRequest{URL: ""},
			wantErr: "url is required",
		},
		{
			name:    "malformed URL",
			request: CreateLinkRequest{URL: "http://[::1"},
			wantErr: "url must be a valid URL",
		},
		{
			name:    "unsupported scheme",
			request: CreateLinkRequest{URL: "ftp://example.com"},
			wantErr: "url must use http or https scheme",
		},
		{
			name:    "URL without host",
			request: CreateLinkRequest{URL: "http://"},
			wantErr: "url must include a host",
		},
		{
			name:    "URL with userinfo",
			request: CreateLinkRequest{URL: "http://user:pass@example.com"}, //nolint:gosec // G101: тестовая фикстура, проверяем отклонение userinfo
			wantErr: "url must not include userinfo",
		},
		{
			name:    "URL with userinfo disguised as host",
			request: CreateLinkRequest{URL: "http://example.com@evil.com"},
			wantErr: "url must not include userinfo",
		},
		{
			name:    "URL longer than 2048 characters",
			request: CreateLinkRequest{URL: longURL},
			wantErr: "url must be between 8 and 2048 characters",
		},
		{
			name:    "expires_at in the past",
			request: CreateLinkRequest{URL: "https://example.com/path", ExpiresAt: &past},
			wantErr: "expires_at must be in the future",
		},
		{
			name:    "expires_at beyond five years",
			request: CreateLinkRequest{URL: "https://example.com/path", ExpiresAt: &tooFar},
			wantErr: "expires_at must be within 5 years",
		},
		{
			name:    "custom_code with invalid characters",
			request: CreateLinkRequest{URL: "https://example.com/path", CustomCode: "bad-code"},
			wantErr: "custom_code must be 5-10 alphanumeric characters",
		},
		{
			name:    "custom_code shorter than five characters",
			request: CreateLinkRequest{URL: "https://example.com/path", CustomCode: "abcd"},
			wantErr: "custom_code must be 5-10 alphanumeric characters",
		},
		{
			name:    "custom_code longer than ten characters",
			request: CreateLinkRequest{URL: "https://example.com/path", CustomCode: "abcdefghijk"},
			wantErr: "custom_code must be 5-10 alphanumeric characters",
		},
		{
			name:    "empty custom_code is allowed",
			request: CreateLinkRequest{URL: "https://example.com/path", CustomCode: ""},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateCreateLink(tt.request)

			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("ValidateCreateLink() error = %v, want nil", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("ValidateCreateLink() error = nil, want %q", tt.wantErr)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("ValidateCreateLink() error = %q, want containing %q", err, tt.wantErr)
			}
		})
	}
}

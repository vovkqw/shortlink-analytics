package analytics

import (
	"context"
	"strings"
	"testing"

	"github.com/vovkqw/shortlink-analytics/internal/config"
)

func TestNewRejectsEmptyAddress(t *testing.T) {
	tests := []struct {
		name string
		cfg  config.Config
	}{
		{
			name: "nil addresses",
			cfg:  config.Config{ClickHousePassword: "sentinel-password"},
		},
		{
			name: "blank address",
			cfg: config.Config{
				ClickHouseAddrs:    []string{"  "},
				ClickHousePassword: "sentinel-password",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn, err := New(context.Background(), tt.cfg)
			if err == nil {
				t.Fatal("New() error = nil, want empty address error")
			}
			if conn != nil {
				t.Fatal("New() conn != nil on error")
			}
			if !strings.Contains(err.Error(), "clickhouse") {
				t.Fatalf("New() error = %q, want clickhouse context", err)
			}
			if strings.Contains(err.Error(), "sentinel-password") {
				t.Fatalf("New() error exposes password: %q", err)
			}
		})
	}
}

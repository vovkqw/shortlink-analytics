package postgres

import (
	"context"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestNewInvalidDSNDoesNotExposeSecrets(t *testing.T) {
	const (
		user     = "sentinel-user"
		password = "sentinel-password-0123456789"
	)
	dsn := "postgres://" + user + ":" + password + "@localhost:5432/shortlink?sslmode=disable&application_name=%zz"

	_, err := New(context.Background(), dsn)
	if err == nil {
		t.Fatal("New() error = nil, want invalid DSN error")
	}

	for _, secret := range []string{password, user, "postgres://", "localhost:5432"} {
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("New() error exposes %q: %q", secret, err)
		}
	}
}

func TestNewConfiguresPoolWithoutConnecting(t *testing.T) {
	// Port 1 is not expected to have a PostgreSQL server. New must not ping,
	// so pool creation still succeeds.
	dsn := newTestDSN()

	pool, err := New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer pool.Close()

	cfg := pool.Config()
	if cfg.MaxConns != 10 {
		t.Fatalf("MaxConns = %d, want 10", cfg.MaxConns)
	}
	if cfg.MinConns != 2 {
		t.Fatalf("MinConns = %d, want 2", cfg.MinConns)
	}
	if cfg.HealthCheckPeriod != 30*time.Second {
		t.Fatalf("HealthCheckPeriod = %v, want 30s", cfg.HealthCheckPeriod)
	}
	if got := cfg.ConnConfig.RuntimeParams["timezone"]; got != "UTC" {
		t.Fatalf("timezone = %q, want UTC", got)
	}
}

func TestNewWithPoolSize(t *testing.T) {
	tests := []struct {
		name    string
		opts    []Option
		wantMax int32
		wantMin int32
	}{
		{name: "no options keeps defaults", wantMax: 10, wantMin: 2},
		{name: "max and min", opts: []Option{WithPoolSize(40, 4)}, wantMax: 40, wantMin: 4},
		{name: "max with zero min", opts: []Option{WithPoolSize(25, 0)}, wantMax: 25, wantMin: 0},
		{name: "min only", opts: []Option{WithPoolSize(0, 6)}, wantMax: 10, wantMin: 6},
		{name: "negative values ignored", opts: []Option{WithPoolSize(-1, -1)}, wantMax: 10, wantMin: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pool, err := New(context.Background(), newTestDSN(), tt.opts...)
			if err != nil {
				t.Fatalf("New() error = %v", err)
			}
			defer pool.Close()

			cfg := pool.Config()
			if cfg.MaxConns != tt.wantMax {
				t.Fatalf("MaxConns = %d, want %d", cfg.MaxConns, tt.wantMax)
			}
			if cfg.MinConns != tt.wantMin {
				t.Fatalf("MinConns = %d, want %d", cfg.MinConns, tt.wantMin)
			}
		})
	}
}

func newTestDSN() string {
	return (&url.URL{
		Scheme: "postgres",
		User:   url.UserPassword("shortlink", "shortlink"),
		Host:   "127.0.0.1:1",
		Path:   "/shortlink",
	}).String() + "?sslmode=disable"
}

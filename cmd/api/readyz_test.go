package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type pingerFunc func(context.Context) error

func (f pingerFunc) Ping(ctx context.Context) error {
	return f(ctx)
}

func TestReadyzOK(t *testing.T) {
	handler := readyz(
		pingerFunc(func(context.Context) error { return nil }),
		pingerFunc(func(context.Context) error { return nil }),
	)

	rec := httptest.NewRecorder()
	handler(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/readyz", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", got)
	}
	want := `{"status":"ok","checks":{"postgres":"up","redis":"up"}}`
	if got := rec.Body.String(); got != want {
		t.Fatalf("body = %q, want %q", got, want)
	}
}

func TestReadyzDependencies(t *testing.T) {
	const internalError = "dial tcp: password=super-secret"

	tests := []struct {
		name       string
		postgres   error
		redis      error
		wantStatus int
		wantBody   string
	}{
		{
			name:       "postgres down",
			postgres:   errors.New(internalError),
			wantStatus: http.StatusServiceUnavailable,
			wantBody:   `{"status":"unavailable","checks":{"postgres":"down","redis":"up"}}`,
		},
		{
			name:       "redis down",
			redis:      errors.New(internalError),
			wantStatus: http.StatusServiceUnavailable,
			wantBody:   `{"status":"unavailable","checks":{"postgres":"up","redis":"down"}}`,
		},
		{
			name:       "both down",
			postgres:   errors.New(internalError),
			redis:      errors.New(internalError),
			wantStatus: http.StatusServiceUnavailable,
			wantBody:   `{"status":"unavailable","checks":{"postgres":"down","redis":"down"}}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler := readyz(
				pingerFunc(func(context.Context) error { return tt.postgres }),
				pingerFunc(func(context.Context) error { return tt.redis }),
			)

			rec := httptest.NewRecorder()
			handler(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/readyz", nil))

			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d", rec.Code, tt.wantStatus)
			}
			if got := rec.Header().Get("Content-Type"); got != "application/json" {
				t.Fatalf("Content-Type = %q, want application/json", got)
			}
			if got := rec.Body.String(); got != tt.wantBody {
				t.Fatalf("body = %q, want %q", got, tt.wantBody)
			}
			if strings.Contains(rec.Body.String(), "super-secret") {
				t.Fatalf("body exposes internal error: %q", rec.Body.String())
			}
		})
	}
}

func TestReadyzPingTimeouts(t *testing.T) {
	var postgresRemaining, redisRemaining time.Duration

	handler := readyz(
		pingerFunc(func(ctx context.Context) error {
			deadline, ok := ctx.Deadline()
			if !ok {
				return errors.New("postgres ping context has no deadline")
			}
			postgresRemaining = time.Until(deadline)
			return nil
		}),
		pingerFunc(func(ctx context.Context) error {
			deadline, ok := ctx.Deadline()
			if !ok {
				return errors.New("redis ping context has no deadline")
			}
			redisRemaining = time.Until(deadline)
			return nil
		}),
	)

	rec := httptest.NewRecorder()
	handler(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/readyz", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if postgresRemaining <= 0 || postgresRemaining > 500*time.Millisecond {
		t.Fatalf("postgres remaining deadline = %v, want (0, 500ms]", postgresRemaining)
	}
	if redisRemaining <= 0 || redisRemaining > 300*time.Millisecond {
		t.Fatalf("redis remaining deadline = %v, want (0, 300ms]", redisRemaining)
	}
}

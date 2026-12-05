package api

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"
	"github.com/vovkqw/shortlink-analytics/internal/events"
	"github.com/vovkqw/shortlink-analytics/internal/link"
)

const testRedirectCode = "abc123"

type fakeRedirectService struct {
	calls     int
	codes     []string
	resolveFn func(context.Context, string) (link.Link, error)
}

func (f *fakeRedirectService) Resolve(ctx context.Context, code string) (link.Link, error) {
	f.calls++
	f.codes = append(f.codes, code)
	if f.resolveFn == nil {
		return link.Link{}, link.ErrNotFound
	}
	return f.resolveFn(ctx, code)
}

type fakePublisher struct {
	calls  int
	events []events.ClickEvent
	result bool
}

func (f *fakePublisher) Publish(_ context.Context, event events.ClickEvent) bool {
	f.calls++
	f.events = append(f.events, event)
	return f.result
}

func serveRedirect(t *testing.T, handler http.Handler, requestID string) *httptest.ResponseRecorder {
	t.Helper()

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/r/"+testRedirectCode, nil)
	routeCtx := chi.NewRouteContext()
	routeCtx.URLParams.Add("code", testRedirectCode)
	req = req.WithContext(context.WithValue(req.Context(), chi.RouteCtxKey, routeCtx))
	if requestID != "" {
		req.Header.Set("X-Request-ID", requestID)
	}

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func TestRedirectHandlerSuccess(t *testing.T) {
	svc := &fakeRedirectService{
		resolveFn: func(_ context.Context, code string) (link.Link, error) {
			if code != "abc123" {
				t.Fatalf("code = %q, want abc123", code)
			}
			return link.Link{Code: code, TargetURL: "https://example.com/target"}, nil
		},
	}

	publisher := &fakePublisher{result: true}
	rec := serveRedirect(t, NewRedirectHandler(svc, publisher, "test-ip-hash-key", discardLogger()), "")

	if rec.Code != http.StatusFound {
		t.Fatalf("status = %d, want 302; body = %q", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Location"); got != "https://example.com/target" {
		t.Fatalf("Location = %q, want https://example.com/target", got)
	}
	if got := rec.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", got)
	}
	if publisher.calls != 1 {
		t.Fatalf("publisher calls = %d, want 1", publisher.calls)
	}

	event := publisher.events[0]
	if event.Code != "abc123" {
		t.Fatalf("published code = %q, want abc123", event.Code)
	}
	if event.SchemaVersion != events.SchemaVersion {
		t.Fatalf("schema_version = %d, want %d", event.SchemaVersion, events.SchemaVersion)
	}
	if event.EventID == uuid.Nil {
		t.Fatal("published event_id is nil")
	}
	if len(event.IPHash) != 64 {
		t.Fatalf("len(ip_hash) = %d, want 64", len(event.IPHash))
	}
	if _, err := hex.DecodeString(event.IPHash); err != nil {
		t.Fatalf("ip_hash is not hex: %v", err)
	}
	if event.Device == "" {
		t.Fatal("published device is empty")
	}
}

func TestRedirectHandlerErrors(t *testing.T) {
	tests := []struct {
		name       string
		err        error
		wantStatus int
	}{
		{name: "not found", err: link.ErrNotFound, wantStatus: http.StatusNotFound},
		{name: "expired", err: link.ErrExpired, wantStatus: http.StatusGone},
		{name: "disabled", err: link.ErrDisabled, wantStatus: http.StatusGone},
		{
			name:       "unavailable",
			err:        fmt.Errorf("connect postgres password=super-secret: %w", link.ErrUnavailable),
			wantStatus: http.StatusServiceUnavailable,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := &fakeRedirectService{
				resolveFn: func(context.Context, string) (link.Link, error) {
					return link.Link{}, tt.err
				},
			}
			publisher := &fakePublisher{result: true}

			rec := serveRedirect(t, NewRedirectHandler(svc, publisher, "test-ip-hash-key", discardLogger()), "")

			if publisher.calls != 0 {
				t.Fatalf("publisher calls = %d, want 0", publisher.calls)
			}
			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d; body = %q", rec.Code, tt.wantStatus, rec.Body.String())
			}
			if got := rec.Header().Get("Content-Type"); got != "application/problem+json" {
				t.Fatalf("Content-Type = %q, want application/problem+json", got)
			}
			problem := decodeProblem(t, rec)
			if problem.Status != tt.wantStatus {
				t.Fatalf("problem.status = %d, want %d", problem.Status, tt.wantStatus)
			}
			if problem.Instance != "/r/abc123" {
				t.Fatalf("problem.instance = %q, want /r/abc123", problem.Instance)
			}
			if tt.wantStatus == http.StatusServiceUnavailable {
				if problem.Title != "service unavailable" || problem.Detail != "dependency unavailable" {
					t.Fatalf("problem = %+v, want service unavailable/dependency unavailable", problem)
				}
				if strings.Contains(rec.Body.String(), "super-secret") {
					t.Fatalf("response leaks internal error: %s", rec.Body.String())
				}
			}
		})
	}
}

func TestRedirectHandlerGenericError(t *testing.T) {
	const internalError = "database password=super-secret"
	svc := &fakeRedirectService{
		resolveFn: func(context.Context, string) (link.Link, error) {
			return link.Link{}, errors.New(internalError)
		},
	}

	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	publisher := &fakePublisher{result: true}
	handler := middleware.RequestID(NewRedirectHandler(svc, publisher, "test-ip-hash-key", logger))

	rec := serveRedirect(t, handler, "req-redirect-500")

	if publisher.calls != 0 {
		t.Fatalf("publisher calls = %d, want 0", publisher.calls)
	}
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500; body = %q", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Content-Type"); got != "application/problem+json" {
		t.Fatalf("Content-Type = %q, want application/problem+json", got)
	}
	if strings.Contains(rec.Body.String(), "super-secret") {
		t.Fatalf("response exposes internal error: %q", rec.Body.String())
	}
	if problem := decodeProblem(t, rec); problem.Status != http.StatusInternalServerError {
		t.Fatalf("problem.status = %d, want 500", problem.Status)
	}

	entry := findLogEntry(t, decodeLogEntries(t, &logs), "redirect failed")
	if got := entry["request_id"]; got != "req-redirect-500" {
		t.Fatalf("log request_id = %v, want req-redirect-500", got)
	}
}

func TestRedirectHandlerNilPublisher(t *testing.T) {
	svc := &fakeRedirectService{
		resolveFn: func(_ context.Context, code string) (link.Link, error) {
			return link.Link{Code: code, TargetURL: "https://example.com/target"}, nil
		},
	}

	rec := serveRedirect(t, NewRedirectHandler(svc, nil, "test-ip-hash-key", discardLogger()), "")

	if rec.Code != http.StatusFound {
		t.Fatalf("status = %d, want 302; body = %q", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Location"); got != "https://example.com/target" {
		t.Fatalf("Location = %q, want https://example.com/target", got)
	}
}

func TestRedirectHandlerPublishFalseStill302(t *testing.T) {
	svc := &fakeRedirectService{
		resolveFn: func(_ context.Context, code string) (link.Link, error) {
			return link.Link{Code: code, TargetURL: "https://example.com/target"}, nil
		},
	}
	publisher := &fakePublisher{result: false}

	rec := serveRedirect(t, NewRedirectHandler(svc, publisher, "test-ip-hash-key", discardLogger()), "")

	if rec.Code != http.StatusFound {
		t.Fatalf("status = %d, want 302; body = %q", rec.Code, rec.Body.String())
	}
	if publisher.calls != 1 {
		t.Fatalf("publisher calls = %d, want 1", publisher.calls)
	}
}

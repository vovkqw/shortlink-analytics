package api

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/vovkqw/shortlink-analytics/internal/link"
)

const testAPIKey = "test-api-key"

func newRouterTestHandler(t *testing.T, svc LinkService, redirects ...RedirectService) (http.Handler, *bytes.Buffer) {
	t.Helper()

	var redirectSvc RedirectService
	if len(redirects) > 0 {
		redirectSvc = redirects[0]
	} else {
		redirectSvc = &fakeRedirectService{
			resolveFn: func(context.Context, string) (link.Link, error) {
				return link.Link{}, link.ErrNotFound
			},
		}
	}

	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))

	router := NewRouter(Deps{
		Logger:        logger,
		Links:         svc,
		Redirects:     redirectSvc,
		APIKey:        testAPIKey,
		PublicBaseURL: "http://short.test",
		TrustProxy:    false,
		Health: func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		},
		Ready: func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		},
	})

	return router, &logs
}

func serveRequest(t *testing.T, handler http.Handler, method, path, body string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()

	req := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(body))
	for name, value := range headers {
		req.Header.Set(name, value)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func decodeLogEntries(t *testing.T, logs *bytes.Buffer) []map[string]any {
	t.Helper()

	var entries []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		if line == "" {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("decode log line: %v; line = %q", err, line)
		}
		entries = append(entries, entry)
	}
	return entries
}

func findLogEntry(t *testing.T, entries []map[string]any, msg string) map[string]any {
	t.Helper()

	for _, entry := range entries {
		if entry["msg"] == msg {
			return entry
		}
	}
	t.Fatalf("log entry with msg %q not found: %#v", msg, entries)
	return nil
}

func TestRouterCreateLink(t *testing.T) {
	handler, _ := newRouterTestHandler(t, successfulService())

	rec := serveRequest(t, handler, http.MethodPost, "/api/v1/links",
		`{"url":"https://example.com/redirect-fixture"}`,
		map[string]string{"X-API-Key": testAPIKey, "Content-Type": "application/json"},
	)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201; body = %q", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", got)
	}
	if rec.Header().Get("X-Request-ID") == "" {
		t.Fatal("X-Request-ID is empty")
	}

	var response CreateLinkResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode response: %v; body = %q", err, rec.Body.String())
	}
	if response.Code != "Code123" {
		t.Fatalf("code = %q, want Code123", response.Code)
	}
	if response.ShortURL != "http://short.test/r/Code123" {
		t.Fatalf("short_url = %q, want http://short.test/r/Code123", response.ShortURL)
	}
	if response.CreatedAt.IsZero() {
		t.Fatal("created_at is zero")
	}
}

func TestRouterAuth(t *testing.T) {
	tests := []struct {
		name string
		key  string
	}{
		{name: "missing", key: ""},
		{name: "wrong", key: "wrong-key"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler, _ := newRouterTestHandler(t, successfulService())
			headers := map[string]string{"Content-Type": "application/json"}
			if tt.key != "" {
				headers["X-API-Key"] = tt.key
			}

			rec := serveRequest(t, handler, http.MethodPost, "/api/v1/links",
				`{"url":"https://example.com/redirect-fixture"}`, headers,
			)

			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401; body = %q", rec.Code, rec.Body.String())
			}
			if got := rec.Header().Get("Content-Type"); got != "application/problem+json" {
				t.Fatalf("Content-Type = %q, want application/problem+json", got)
			}
			problem := decodeProblem(t, rec)
			if problem.Status != http.StatusUnauthorized {
				t.Fatalf("problem.status = %d, want 401", problem.Status)
			}
		})
	}
}

func TestRouterDoesNotLogAPIKey(t *testing.T) {
	handler, logs := newRouterTestHandler(t, successfulService())

	rec := serveRequest(t, handler, http.MethodPost, "/api/v1/links",
		`{"url":"https://example.com/security-fixture"}`,
		map[string]string{"X-API-Key": testAPIKey, "Content-Type": "application/json"},
	)
	if rec.Code != http.StatusCreated {
		t.Fatalf("valid key status = %d, want 201; body = %q", rec.Code, rec.Body.String())
	}

	rec = serveRequest(t, handler, http.MethodPost, "/api/v1/links",
		`{"url":"https://example.com/security-fixture"}`,
		map[string]string{"X-API-Key": "wrong-api-key", "Content-Type": "application/json"},
	)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("wrong key status = %d, want 401; body = %q", rec.Code, rec.Body.String())
	}

	logged := logs.String()
	if logged == "" {
		t.Fatal("request logs are empty")
	}
	for _, forbidden := range []string{testAPIKey, "wrong-api-key", "X-API-Key"} {
		if strings.Contains(logged, forbidden) {
			t.Fatalf("logs contain %q: %q", forbidden, logged)
		}
	}
}

func TestRouterMethodNotAllowed(t *testing.T) {
	handler, _ := newRouterTestHandler(t, successfulService())

	rec := serveRequest(t, handler, http.MethodGet, "/api/v1/links", "",
		map[string]string{"X-API-Key": testAPIKey},
	)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405; body = %q", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Content-Type"); got != "application/problem+json" {
		t.Fatalf("Content-Type = %q, want application/problem+json", got)
	}
	if problem := decodeProblem(t, rec); problem.Status != http.StatusMethodNotAllowed {
		t.Fatalf("problem.status = %d, want 405", problem.Status)
	}
}

func TestRouterNotFound(t *testing.T) {
	handler, _ := newRouterTestHandler(t, successfulService())

	rec := serveRequest(t, handler, http.MethodGet, "/unknown", "", nil)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404; body = %q", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Content-Type"); got != "application/problem+json" {
		t.Fatalf("Content-Type = %q, want application/problem+json", got)
	}
	if problem := decodeProblem(t, rec); problem.Status != http.StatusNotFound {
		t.Fatalf("problem.status = %d, want 404", problem.Status)
	}
}

func TestRouterRequestIDAndLogging(t *testing.T) {
	handler, logs := newRouterTestHandler(t, successfulService())
	const requestID = "req-router-123"

	rec := serveRequest(t, handler, http.MethodPost, "/api/v1/links",
		`{"url":"https://example.com/redirect-fixture"}`,
		map[string]string{
			"X-API-Key":    testAPIKey,
			"X-Request-ID": requestID,
			"Content-Type": "application/json",
		},
	)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201", rec.Code)
	}
	if got := rec.Header().Get("X-Request-ID"); got != requestID {
		t.Fatalf("X-Request-ID = %q, want %q", got, requestID)
	}

	entry := findLogEntry(t, decodeLogEntries(t, logs), "http request")
	if got := entry["request_id"]; got != requestID {
		t.Fatalf("log request_id = %v, want %q", got, requestID)
	}
	if got := entry["method"]; got != http.MethodPost {
		t.Fatalf("log method = %v, want POST", got)
	}
	if got := entry["route"]; got == "" || got == nil {
		t.Fatalf("log route is empty: %#v", entry)
	}
	if got := entry["status"]; got != float64(http.StatusCreated) {
		t.Fatalf("log status = %v, want 201", got)
	}
	if _, ok := entry["duration_ms"]; !ok {
		t.Fatalf("log duration_ms is missing: %#v", entry)
	}
}

func TestRouterPanicRecovery(t *testing.T) {
	svc := &fakeLinkService{
		createFn: func(context.Context, link.CreateInput) (link.Link, error) {
			panic("boom")
		},
	}
	handler, logs := newRouterTestHandler(t, svc)

	rec := serveRequest(t, handler, http.MethodPost, "/api/v1/links",
		`{"url":"https://example.com/redirect-fixture"}`,
		map[string]string{"X-API-Key": testAPIKey, "Content-Type": "application/json"},
	)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500; body = %q", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Content-Type"); got != "application/problem+json" {
		t.Fatalf("Content-Type = %q, want application/problem+json", got)
	}
	if strings.Contains(rec.Body.String(), "boom") {
		t.Fatalf("response exposes panic: %q", rec.Body.String())
	}
	if problem := decodeProblem(t, rec); problem.Status != http.StatusInternalServerError {
		t.Fatalf("problem.status = %d, want 500", problem.Status)
	}

	entries := decodeLogEntries(t, logs)
	panicEntry := findLogEntry(t, entries, "panic recovered")
	if got := panicEntry["panic"]; got != "boom" {
		t.Fatalf("log panic = %v, want boom", got)
	}
	if stack, ok := panicEntry["stack"].(string); !ok || stack == "" {
		t.Fatalf("log stack is missing: %#v", panicEntry)
	}

	requestEntry := findLogEntry(t, entries, "http request")
	if got := requestEntry["status"]; got != float64(http.StatusInternalServerError) {
		t.Fatalf("log status = %v, want 500", got)
	}
}

func TestRouterHealthAndReady(t *testing.T) {
	handler, _ := newRouterTestHandler(t, successfulService())

	for _, path := range []string{"/healthz", "/readyz"} {
		rec := serveRequest(t, handler, http.MethodGet, path, "", nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200; body = %q", path, rec.Code, rec.Body.String())
		}
	}
}

func TestRouterRedirectPublic(t *testing.T) {
	redirectSvc := &fakeRedirectService{
		resolveFn: func(_ context.Context, code string) (link.Link, error) {
			return link.Link{Code: code, TargetURL: "https://example.com/target"}, nil
		},
	}
	handler, _ := newRouterTestHandler(t, successfulService(), redirectSvc)

	rec := serveRequest(t, handler, http.MethodGet, "/r/abc123", "", nil)

	if rec.Code != http.StatusFound {
		t.Fatalf("status = %d, want 302; body = %q", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Location"); got != "https://example.com/target" {
		t.Fatalf("Location = %q, want https://example.com/target", got)
	}
	if got := rec.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", got)
	}
}

func TestRouterRedirectErrors(t *testing.T) {
	tests := []struct {
		name       string
		err        error
		wantStatus int
	}{
		{name: "not found", err: link.ErrNotFound, wantStatus: http.StatusNotFound},
		{name: "expired", err: link.ErrExpired, wantStatus: http.StatusGone},
		{name: "disabled", err: link.ErrDisabled, wantStatus: http.StatusGone},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			redirectSvc := &fakeRedirectService{
				resolveFn: func(context.Context, string) (link.Link, error) {
					return link.Link{}, tt.err
				},
			}
			handler, _ := newRouterTestHandler(t, successfulService(), redirectSvc)

			rec := serveRequest(t, handler, http.MethodGet, "/r/abc123", "", nil)

			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d; body = %q", rec.Code, tt.wantStatus, rec.Body.String())
			}
			if got := rec.Header().Get("Content-Type"); got != "application/problem+json" {
				t.Fatalf("Content-Type = %q, want application/problem+json", got)
			}
			if problem := decodeProblem(t, rec); problem.Status != tt.wantStatus {
				t.Fatalf("problem.status = %d, want %d", problem.Status, tt.wantStatus)
			}
		})
	}
}

func TestRouterRequestTimeoutConfigured(t *testing.T) {
	if requestTimeout != 15*time.Second {
		t.Fatalf("requestTimeout = %v, want 15s", requestTimeout)
	}
}

package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

type fakeRateMetrics struct {
	routes []string
}

func (m *fakeRateMetrics) RateLimited(route string) {
	m.routes = append(m.routes, route)
}

func rateLimitedHandler(t *testing.T, limiter *RateLimiter) http.Handler {
	t.Helper()
	return limiter.Middleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
}

func serveRateLimited(t *testing.T, handler http.Handler, remoteAddr string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", nil)
	req.RemoteAddr = remoteAddr
	for name, value := range headers {
		req.Header.Set(name, value)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func TestRateLimiterBurstAndRetryAfter(t *testing.T) {
	metrics := &fakeRateMetrics{}
	limiter := NewRateLimiter(0.001, 2, "redirect", metrics)
	t.Cleanup(limiter.Close)
	handler := rateLimitedHandler(t, limiter)

	for i := 0; i < 2; i++ {
		if rec := serveRateLimited(t, handler, "192.0.2.1:1234", nil); rec.Code != http.StatusOK {
			t.Fatalf("request %d status = %d, want 200", i+1, rec.Code)
		}
	}

	rec := serveRateLimited(t, handler, "192.0.2.1:1234", nil)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("third request status = %d, want 429", rec.Code)
	}
	if got := rec.Header().Get("Retry-After"); got != "1" {
		t.Fatalf("Retry-After = %q, want 1", got)
	}
	if got := rec.Header().Get("Content-Type"); got != "application/problem+json" {
		t.Fatalf("Content-Type = %q, want application/problem+json", got)
	}
	var problem Problem
	if err := json.Unmarshal(rec.Body.Bytes(), &problem); err != nil {
		t.Fatalf("decode problem: %v", err)
	}
	if problem.Status != http.StatusTooManyRequests || problem.Title != "too many requests" || problem.Detail != "too many requests" {
		t.Fatalf("problem = %+v", problem)
	}
	if len(metrics.routes) != 1 || metrics.routes[0] != "redirect" {
		t.Fatalf("metrics routes = %v, want [redirect]", metrics.routes)
	}
}

func TestRateLimiterIndependentIPs(t *testing.T) {
	limiter := NewRateLimiter(0.001, 1, "redirect", nil)
	t.Cleanup(limiter.Close)
	handler := rateLimitedHandler(t, limiter)

	if rec := serveRateLimited(t, handler, "192.0.2.1:1000", nil); rec.Code != http.StatusOK {
		t.Fatalf("first IP status = %d, want 200", rec.Code)
	}
	if rec := serveRateLimited(t, handler, "192.0.2.2:1000", nil); rec.Code != http.StatusOK {
		t.Fatalf("second IP status = %d, want 200", rec.Code)
	}
	if rec := serveRateLimited(t, handler, "192.0.2.1:2000", nil); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("first IP second request status = %d, want 429", rec.Code)
	}
}

func TestRateLimiterIgnoresForwardedFor(t *testing.T) {
	limiter := NewRateLimiter(0.001, 1, "redirect", nil)
	t.Cleanup(limiter.Close)
	handler := rateLimitedHandler(t, limiter)

	if rec := serveRateLimited(t, handler, "192.0.2.1:1000", map[string]string{"X-Forwarded-For": "198.51.100.1"}); rec.Code != http.StatusOK {
		t.Fatalf("first request status = %d, want 200", rec.Code)
	}
	if rec := serveRateLimited(t, handler, "192.0.2.1:1000", map[string]string{"X-Forwarded-For": "198.51.100.2"}); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("second request status = %d, want 429; XFF must not be the key", rec.Code)
	}
}

func TestRateLimiterDisabled(t *testing.T) {
	for _, rps := range []float64{0, -1} {
		limiter := NewRateLimiter(rps, 0, "redirect", nil)
		handler := rateLimitedHandler(t, limiter)

		for i := 0; i < 20; i++ {
			if rec := serveRateLimited(t, handler, "192.0.2.1:1000", nil); rec.Code != http.StatusOK {
				t.Fatalf("disabled rps=%v request %d status = %d, want 200", rps, i+1, rec.Code)
			}
		}
		limiter.Close()
		limiter.Close()
		if limiter.entries != nil {
			t.Fatalf("disabled limiter created entries: %v", limiter.entries)
		}
	}
}

func TestRateLimiterCleanup(t *testing.T) {
	limiter := NewRateLimiter(0.001, 1, "redirect", nil)
	t.Cleanup(limiter.Close)
	handler := rateLimitedHandler(t, limiter)

	if rec := serveRateLimited(t, handler, "192.0.2.1:1000", nil); rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	now := time.Now()
	limiter.cleanup(now.Add(29 * time.Minute))
	if len(limiter.entries) != 1 {
		t.Fatalf("entries after 29m = %d, want 1", len(limiter.entries))
	}
	limiter.cleanup(now.Add(31 * time.Minute))
	if len(limiter.entries) != 0 {
		t.Fatalf("entries after 31m = %d, want 0", len(limiter.entries))
	}
}

func TestRateLimiterCloseIsIdempotent(_ *testing.T) {
	limiter := NewRateLimiter(1, 1, "redirect", nil)
	limiter.Close()
	limiter.Close()
}

func TestRateLimiterNilMetrics(t *testing.T) {
	limiter := NewRateLimiter(0.001, 1, "redirect", nil)
	t.Cleanup(limiter.Close)
	handler := rateLimitedHandler(t, limiter)

	serveRateLimited(t, handler, "192.0.2.1:1000", nil)
	if rec := serveRateLimited(t, handler, "192.0.2.1:1000", nil); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", rec.Code)
	}
}

package api

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/vovkqw/shortlink-analytics/internal/link"
	"github.com/vovkqw/shortlink-analytics/internal/observability"
)

func newMetricsRouter(t *testing.T, metrics *observability.HTTPMetrics) http.Handler {
	t.Helper()

	return newMetricsRouterWithDeps(t, metrics, successfulService(), nil)
}

func newMetricsRouterWithDeps(t *testing.T, metrics *observability.HTTPMetrics, links LinkService, idem IdempotencyStore) http.Handler {
	t.Helper()

	return NewRouter(Deps{
		Logger:      discardLogger(),
		Links:       links,
		Idempotency: idem,
		Redirects: &fakeRedirectService{
			resolveFn: func(_ context.Context, code string) (link.Link, error) {
				return link.Link{Code: code, TargetURL: "https://example.com/target"}, nil
			},
		},
		APIKey:        testAPIKey,
		PublicBaseURL: "http://short.test",
		Health: func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		},
		Ready: func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		},
		Metrics: metrics,
	})
}

func gatherFamily(t *testing.T, registry *prometheus.Registry, name string) *dto.MetricFamily {
	t.Helper()

	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("Gather() error = %v", err)
	}
	for _, family := range families {
		if family.GetName() == name {
			return family
		}
	}
	t.Fatalf("metric family %q not found", name)
	return nil
}

func metricLabel(metric *dto.Metric, name string) string {
	for _, label := range metric.Label {
		if label.GetName() == name {
			return label.GetValue()
		}
	}
	return ""
}

func TestMetricsMiddlewareRoutes(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics := observability.NewHTTPMetrics(registry)
	router := newMetricsRouter(t, metrics)

	for _, path := range []string{"/healthz", "/r/abc123", "/unknown"} {
		_ = serveRequest(t, router, http.MethodGet, path, "", nil)
	}

	family := gatherFamily(t, registry, "http_requests_total")
	if got := len(family.Metric); got != 3 {
		t.Fatalf("http_requests_total series = %d, want 3", got)
	}

	routes := make(map[string]bool)
	for _, metric := range family.Metric {
		route := metricLabel(metric, "route")
		routes[route] = true
		for _, label := range metric.Label {
			if strings.Contains(label.GetValue(), "abc123") {
				t.Fatalf("metric label exposes raw code: %s=%q", label.GetName(), label.GetValue())
			}
		}
	}
	for _, route := range []string{"/healthz", "/r/{code}", "unmatched"} {
		if !routes[route] {
			t.Fatalf("route %q not found in http_requests_total: %#v", route, routes)
		}
	}

	checks := []struct {
		method string
		route  string
		status string
	}{
		{method: http.MethodGet, route: "/healthz", status: "200"},
		{method: http.MethodGet, route: "/r/{code}", status: "302"},
		{method: http.MethodGet, route: "unmatched", status: "404"},
	}
	for _, check := range checks {
		got := testutil.ToFloat64(metrics.Requests.WithLabelValues(check.method, check.route, check.status))
		if got != 1 {
			t.Fatalf("http_requests_total{method=%q,route=%q,status=%q} = %v, want 1",
				check.method, check.route, check.status, got)
		}
	}

	histFamily := gatherFamily(t, registry, "http_request_duration_seconds")
	if len(histFamily.Metric) == 0 {
		t.Fatal("http_request_duration_seconds has no series")
	}
	histogram := histFamily.Metric[0].GetHistogram()
	finiteBuckets := 0
	for _, bucket := range histogram.Bucket {
		if !math.IsInf(bucket.GetUpperBound(), 1) {
			finiteBuckets++
		}
	}
	if finiteBuckets != 9 {
		t.Fatalf("http_request_duration_seconds buckets = %d, want 9 finite buckets", finiteBuckets)
	}
}

func TestMetricsMiddlewareSeriesBounded(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics := observability.NewHTTPMetrics(registry)
	router := newMetricsRouter(t, metrics)

	const requests = 1000
	for i := 0; i < requests; i++ {
		rec := serveRequest(t, router, http.MethodGet, "/healthz", "", nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /healthz status = %d, want 200", rec.Code)
		}
	}

	family := gatherFamily(t, registry, "http_requests_total")
	if got := len(family.Metric); got != 1 {
		t.Fatalf("http_requests_total series = %d, want 1", got)
	}
	got := testutil.ToFloat64(metrics.Requests.WithLabelValues(http.MethodGet, "/healthz", "200"))
	if got < requests {
		t.Fatalf("http_requests_total{method=GET,route=/healthz,status=200} = %v, want >= %d", got, requests)
	}
}

func TestMetricsMiddlewareNormalizesMethod(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics := observability.NewHTTPMetrics(registry)
	handler := metricsMiddleware(metrics)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))

	const requests = 200
	for i := 1; i <= requests; i++ {
		method := fmt.Sprintf("M%d", i)
		req := httptest.NewRequestWithContext(t.Context(), method, "/unknown", nil)
		routeCtx := chi.NewRouteContext()
		req = req.WithContext(context.WithValue(req.Context(), chi.RouteCtxKey, routeCtx))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("method %s status = %d, want 404", method, rec.Code)
		}
	}

	family := gatherFamily(t, registry, "http_requests_total")
	if got := len(family.Metric); got != 1 {
		t.Fatalf("http_requests_total series = %d, want 1", got)
	}
	metric := family.Metric[0]
	if got := metricLabel(metric, "method"); got != "OTHER" {
		t.Fatalf("method label = %q, want OTHER", got)
	}
	if got := metricLabel(metric, "route"); got != "unmatched" {
		t.Fatalf("route label = %q, want unmatched", got)
	}
	if got := metricLabel(metric, "status"); got != "404" {
		t.Fatalf("status label = %q, want 404", got)
	}
	if got := testutil.ToFloat64(metrics.Requests.WithLabelValues("OTHER", "unmatched", "404")); got != requests {
		t.Fatalf("http_requests_total{method=OTHER,route=unmatched,status=404} = %v, want %d", got, requests)
	}
}

func TestMetricsMiddlewareNormalizesMethodInRouter(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics := observability.NewHTTPMetrics(registry)
	router := newMetricsRouter(t, metrics)

	const requests = 200
	for i := 1; i <= requests; i++ {
		method := fmt.Sprintf("M%d", i)
		rec := serveRequest(t, router, method, "/unknown", "", nil)
		// chi v5.5.0 rejects an unknown method with 405 before route lookup.
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("method %s status = %d, want 405", method, rec.Code)
		}
	}

	family := gatherFamily(t, registry, "http_requests_total")
	if got := len(family.Metric); got != 1 {
		t.Fatalf("http_requests_total series = %d, want 1", got)
	}
	metric := family.Metric[0]
	if got := metricLabel(metric, "method"); got != "OTHER" {
		t.Fatalf("method label = %q, want OTHER", got)
	}
	if got := metricLabel(metric, "route"); got != "unmatched" {
		t.Fatalf("route label = %q, want unmatched", got)
	}
	if got := metricLabel(metric, "status"); got != "405" {
		t.Fatalf("status label = %q, want 405", got)
	}
	if got := testutil.ToFloat64(metrics.Requests.WithLabelValues("OTHER", "unmatched", "405")); got != requests {
		t.Fatalf("http_requests_total{method=OTHER,route=unmatched,status=405} = %v, want %d", got, requests)
	}
}

func TestLinkCreatedTotal(t *testing.T) {
	const body = `{"url":"https://example.com/metrics"}`
	headers := map[string]string{
		"X-API-Key":    testAPIKey,
		"Content-Type": "application/json",
	}

	t.Run("successful create increments", func(t *testing.T) {
		registry := prometheus.NewRegistry()
		metrics := observability.NewHTTPMetrics(registry)
		router := newMetricsRouter(t, metrics)

		rec := serveRequest(t, router, http.MethodPost, "/api/v1/links", body, headers)
		if rec.Code != http.StatusCreated {
			t.Fatalf("status = %d, want 201; body = %q", rec.Code, rec.Body.String())
		}
		if got := testutil.ToFloat64(metrics.LinkCreatedTotal); got != 1 {
			t.Fatalf("link_created_total = %v, want 1", got)
		}
		gatherFamily(t, registry, "link_created_total")
	})

	t.Run("bad request does not increment", func(t *testing.T) {
		registry := prometheus.NewRegistry()
		metrics := observability.NewHTTPMetrics(registry)
		router := newMetricsRouter(t, metrics)

		rec := serveRequest(t, router, http.MethodPost, "/api/v1/links", `{"url":`, headers)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400; body = %q", rec.Code, rec.Body.String())
		}
		if got := testutil.ToFloat64(metrics.LinkCreatedTotal); got != 0 {
			t.Fatalf("link_created_total = %v, want 0", got)
		}
	})

	t.Run("unauthorized does not increment", func(t *testing.T) {
		registry := prometheus.NewRegistry()
		metrics := observability.NewHTTPMetrics(registry)
		router := newMetricsRouter(t, metrics)

		rec := serveRequest(t, router, http.MethodPost, "/api/v1/links", body, nil)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401; body = %q", rec.Code, rec.Body.String())
		}
		if got := testutil.ToFloat64(metrics.LinkCreatedTotal); got != 0 {
			t.Fatalf("link_created_total = %v, want 0", got)
		}
	})

	t.Run("conflict does not increment", func(t *testing.T) {
		registry := prometheus.NewRegistry()
		metrics := observability.NewHTTPMetrics(registry)
		links := &fakeLinkService{
			createFn: func(context.Context, link.CreateInput) (link.Link, error) {
				return link.Link{}, link.ErrCodeTaken
			},
		}
		router := newMetricsRouterWithDeps(t, metrics, links, nil)

		rec := serveRequest(t, router, http.MethodPost, "/api/v1/links", body, headers)
		if rec.Code != http.StatusConflict {
			t.Fatalf("status = %d, want 409; body = %q", rec.Code, rec.Body.String())
		}
		if got := testutil.ToFloat64(metrics.LinkCreatedTotal); got != 0 {
			t.Fatalf("link_created_total = %v, want 0", got)
		}
	})

	t.Run("idempotent replay does not increment", func(t *testing.T) {
		registry := prometheus.NewRegistry()
		metrics := observability.NewHTTPMetrics(registry)
		router := newMetricsRouterWithDeps(t, metrics, successfulService(), newFakeIdem())
		requestHeaders := map[string]string{
			"X-API-Key":       testAPIKey,
			"Content-Type":    "application/json",
			"Idempotency-Key": "metrics-replay",
		}

		first := serveRequest(t, router, http.MethodPost, "/api/v1/links", body, requestHeaders)
		if first.Code != http.StatusCreated {
			t.Fatalf("first status = %d, want 201; body = %q", first.Code, first.Body.String())
		}
		if got := testutil.ToFloat64(metrics.LinkCreatedTotal); got != 1 {
			t.Fatalf("link_created_total after first request = %v, want 1", got)
		}

		replay := serveRequest(t, router, http.MethodPost, "/api/v1/links", body, requestHeaders)
		if replay.Code != http.StatusOK {
			t.Fatalf("replay status = %d, want 200; body = %q", replay.Code, replay.Body.String())
		}
		if got := testutil.ToFloat64(metrics.LinkCreatedTotal); got != 1 {
			t.Fatalf("link_created_total after replay = %v, want 1", got)
		}
	})
}

func TestMetricsEndpointOnAPIPortNotFound(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics := observability.NewHTTPMetrics(registry)
	router := newMetricsRouter(t, metrics)

	rec := serveRequest(t, router, http.MethodGet, "/metrics", "", nil)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("GET /metrics status = %d, want 404; body = %q", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Content-Type"); got != "application/problem+json" {
		t.Fatalf("Content-Type = %q, want application/problem+json", got)
	}
}

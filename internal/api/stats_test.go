package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/vovkqw/shortlink-analytics/internal/analytics"
	"github.com/vovkqw/shortlink-analytics/internal/link"
	"github.com/vovkqw/shortlink-analytics/internal/observability"
)

type fakeStatsLinkGetter struct {
	result link.Link
	err    error
	calls  int
}

func (f *fakeStatsLinkGetter) Get(context.Context, string) (link.Link, error) {
	f.calls++
	return f.result, f.err
}

type fakeStatsRepository struct {
	result analytics.Stats
	err    error
	calls  int
	from   time.Time
	to     time.Time
	group  string
}

func (f *fakeStatsRepository) Stats(_ context.Context, _ string, from, to time.Time, group string) (analytics.Stats, error) {
	f.calls++
	f.from = from
	f.to = to
	f.group = group
	return f.result, f.err
}

type fakeStatsMetrics struct {
	groups []string
}

func (f *fakeStatsMetrics) StatsRequest(group string) {
	f.groups = append(f.groups, group)
}

func serveStats(t *testing.T, links LinkGetter, stats StatsRepository, code, query string, metrics ...StatsMetrics) *httptest.ResponseRecorder {
	t.Helper()

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/links/"+code+"/stats"+query, nil)
	routeCtx := chi.NewRouteContext()
	routeCtx.URLParams.Add("code", code)
	req = req.WithContext(context.WithValue(req.Context(), chi.RouteCtxKey, routeCtx))

	rec := httptest.NewRecorder()
	NewStatsHandler(links, stats, discardLogger(), metrics...).ServeHTTP(rec, req)
	return rec
}

func TestStatsHandlerMetrics(t *testing.T) {
	tests := []struct {
		name       string
		query      string
		wantStatus int
		wantGroups []string
	}{
		{
			name:       "hour",
			query:      "?group=hour",
			wantStatus: http.StatusOK,
			wantGroups: []string{"hour"},
		},
		{
			name:       "day",
			query:      "?group=day",
			wantStatus: http.StatusOK,
			wantGroups: []string{"day"},
		},
		{
			name:       "default hour",
			query:      "",
			wantStatus: http.StatusOK,
			wantGroups: []string{"hour"},
		},
		{
			name:       "invalid group",
			query:      "?group=week",
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "valid group before range validation",
			query:      "?group=day&from=not-a-time",
			wantStatus: http.StatusBadRequest,
			wantGroups: []string{"day"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			links := &fakeStatsLinkGetter{result: link.Link{Code: "abc123"}}
			stats := &fakeStatsRepository{}
			metrics := &fakeStatsMetrics{}

			rec := serveStats(t, links, stats, "abc123", tt.query, metrics)

			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d; body = %q", rec.Code, tt.wantStatus, rec.Body.String())
			}
			if len(metrics.groups) != len(tt.wantGroups) {
				t.Fatalf("stats metric groups = %#v, want %#v", metrics.groups, tt.wantGroups)
			}
			for i, want := range tt.wantGroups {
				if metrics.groups[i] != want {
					t.Fatalf("stats metric group[%d] = %q, want %q", i, metrics.groups[i], want)
				}
			}
		})
	}
}

func TestStatsRequestsTotalThroughRouter(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics := observability.NewHTTPMetrics(registry)
	router := NewRouter(Deps{
		Logger:     discardLogger(),
		LinkLookup: &fakeStatsLinkGetter{result: link.Link{Code: "abc123"}},
		Stats:      &fakeStatsRepository{},
		APIKey:     testAPIKey,
		Health: func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		},
		Ready: func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		},
		Metrics: metrics,
	})

	rec := serveRequest(t, router, http.MethodGet, "/api/v1/links/abc123/stats?group=day", "",
		map[string]string{"X-API-Key": testAPIKey})
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %q", rec.Code, rec.Body.String())
	}
	if got := testutil.ToFloat64(metrics.StatsRequests.WithLabelValues("day")); got != 1 {
		t.Fatalf("stats_requests_total{group=day} = %v, want 1", got)
	}
	if got := testutil.ToFloat64(metrics.StatsRequests.WithLabelValues("hour")); got != 0 {
		t.Fatalf("stats_requests_total{group=hour} = %v, want 0", got)
	}

	family := gatherFamily(t, registry, "stats_requests_total")
	if got := len(family.Metric); got != 2 {
		t.Fatalf("stats_requests_total series = %d, want 2", got)
	}
}

func TestStatsHandlerSuccess(t *testing.T) {
	links := &fakeStatsLinkGetter{result: link.Link{Code: "abc123"}}
	stats := &fakeStatsRepository{result: analytics.Stats{
		TotalClicks:    10,
		UniqueVisitors: 5,
		Series: []analytics.SeriesPoint{
			{TS: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC), Clicks: 2, UniqueVisitors: 2},
			{TS: time.Date(2026, 12, 1, 11, 0, 0, 0, time.UTC), Clicks: 3, UniqueVisitors: 2},
			{TS: time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC), Clicks: 5, UniqueVisitors: 3},
		},
		TopReferers: []analytics.RefererStat{
			{Referer: "(direct)", Clicks: 4},
			{Referer: "https://a", Clicks: 3},
			{Referer: "https://b", Clicks: 3},
		},
		Devices: map[string]uint64{
			"mobile":  3,
			"desktop": 3,
			"tablet":  2,
			"other":   2,
		},
	}}

	rec := serveStats(t, links, stats, "abc123",
		"?from=2026-12-01T00:00:00Z&to=2026-12-02T00:00:00Z&group=hour")

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %q", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", got)
	}

	var response StatsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode response: %v; body = %q", err, rec.Body.String())
	}
	if response.Code != "abc123" {
		t.Fatalf("code = %q, want abc123", response.Code)
	}
	if !response.From.Equal(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)) ||
		!response.To.Equal(time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("range = %v..%v", response.From, response.To)
	}
	if response.TotalClicks != 10 || response.UniqueVisitors != 5 {
		t.Fatalf("totals = %d/%d, want 10/5", response.TotalClicks, response.UniqueVisitors)
	}
	if len(response.Series) != 3 {
		t.Fatalf("series len = %d, want 3", len(response.Series))
	}
	var seriesClicks uint64
	for _, point := range response.Series {
		seriesClicks += point.Clicks
		if point.TS.Location() != time.UTC {
			t.Fatalf("series ts location = %v, want UTC", point.TS.Location())
		}
	}
	if seriesClicks != response.TotalClicks {
		t.Fatalf("series sum = %d, total = %d", seriesClicks, response.TotalClicks)
	}
	wantReferers := []TopReferer{
		{Referer: "(direct)", Clicks: 4},
		{Referer: "https://a", Clicks: 3},
		{Referer: "https://b", Clicks: 3},
	}
	if len(response.TopReferers) != len(wantReferers) {
		t.Fatalf("top_referers = %#v, want %#v", response.TopReferers, wantReferers)
	}
	for i, want := range wantReferers {
		if response.TopReferers[i] != want {
			t.Fatalf("top_referers[%d] = %#v, want %#v", i, response.TopReferers[i], want)
		}
	}
	if response.Devices == nil {
		t.Fatal("devices = nil, want map")
	}
	wantDevices := map[string]uint64{
		"mobile":  3,
		"desktop": 3,
		"tablet":  2,
		"other":   2,
	}
	for device, want := range wantDevices {
		if got := response.Devices[device]; got != want {
			t.Fatalf("devices[%q] = %d, want %d", device, got, want)
		}
	}
	var deviceSum uint64
	for _, clicks := range response.Devices {
		deviceSum += clicks
	}
	if deviceSum != response.TotalClicks {
		t.Fatalf("devices sum = %d, total = %d", deviceSum, response.TotalClicks)
	}
	if response.Approximate {
		t.Fatal("approximate = true, want false")
	}
	if links.calls != 1 || stats.calls != 1 {
		t.Fatalf("calls link/stats = %d/%d, want 1/1", links.calls, stats.calls)
	}
	if stats.group != "hour" {
		t.Fatalf("stats group = %q, want hour", stats.group)
	}
}

func TestStatsHandlerDefaults(t *testing.T) {
	t.Run("no parameters", func(t *testing.T) {
		links := &fakeStatsLinkGetter{result: link.Link{Code: "abc123"}}
		stats := &fakeStatsRepository{}
		before := time.Now().UTC()
		rec := serveStats(t, links, stats, "abc123", "")
		after := time.Now().UTC()

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		if stats.group != "hour" {
			t.Fatalf("group = %q, want hour", stats.group)
		}
		if got := stats.to.Sub(stats.from); got != 24*time.Hour {
			t.Fatalf("range = %v, want 24h", got)
		}
		if stats.to.Before(before) || stats.to.After(after) {
			t.Fatalf("to = %v, want in [%v, %v]", stats.to, before, after)
		}
	})

	t.Run("only from", func(t *testing.T) {
		links := &fakeStatsLinkGetter{result: link.Link{Code: "abc123"}}
		stats := &fakeStatsRepository{}
		from := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
		rec := serveStats(t, links, stats, "abc123", "?from=2026-12-01T00:00:00Z")

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		if !stats.from.Equal(from) {
			t.Fatalf("from = %v, want %v", stats.from, from)
		}
		if !stats.to.After(from) {
			t.Fatalf("to = %v, want after from", stats.to)
		}
	})

	t.Run("only to", func(t *testing.T) {
		links := &fakeStatsLinkGetter{result: link.Link{Code: "abc123"}}
		stats := &fakeStatsRepository{}
		to := time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)
		rec := serveStats(t, links, stats, "abc123", "?to=2026-12-02T00:00:00Z")

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		if !stats.to.Equal(to) || !stats.from.Equal(to.Add(-24*time.Hour)) {
			t.Fatalf("range = %v..%v, want %v..%v", stats.from, stats.to, to.Add(-24*time.Hour), to)
		}
	})
}

func TestStatsHandlerGroupDay(t *testing.T) {
	links := &fakeStatsLinkGetter{result: link.Link{Code: "abc123"}}
	stats := &fakeStatsRepository{}

	rec := serveStats(t, links, stats, "abc123",
		"?from=2026-12-01T00:00:00Z&to=2026-12-02T00:00:00Z&group=day")

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if stats.group != "day" {
		t.Fatalf("group = %q, want day", stats.group)
	}
}

func TestStatsHandlerValidation(t *testing.T) {
	tests := []struct {
		name  string
		query string
	}{
		{name: "bad from", query: "?from=not-a-time"},
		{name: "bad to", query: "?to=not-a-time"},
		{name: "from after to", query: "?from=2026-12-02T00:00:00Z&to=2026-12-01T00:00:00Z"},
		{name: "range over 90 days", query: "?from=2026-08-01T00:00:00Z&to=2026-12-07T00:00:00Z"},
		{name: "future to", query: "?to=2999-01-01T00:00:00Z"},
		{name: "bad group", query: "?group=week"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			links := &fakeStatsLinkGetter{result: link.Link{Code: "abc123"}}
			stats := &fakeStatsRepository{}
			rec := serveStats(t, links, stats, "abc123", tt.query)

			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body = %q", rec.Code, rec.Body.String())
			}
			if got := rec.Header().Get("Content-Type"); got != "application/problem+json" {
				t.Fatalf("Content-Type = %q, want application/problem+json", got)
			}
			if links.calls != 0 || stats.calls != 0 {
				t.Fatalf("calls link/stats = %d/%d, want 0/0", links.calls, stats.calls)
			}
		})
	}
}

func TestStatsHandlerNotFound(t *testing.T) {
	links := &fakeStatsLinkGetter{err: link.ErrNotFound}
	stats := &fakeStatsRepository{}

	rec := serveStats(t, links, stats, "missing",
		"?from=2026-12-01T00:00:00Z&to=2026-12-02T00:00:00Z")

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", rec.Code)
	}
	if stats.calls != 0 {
		t.Fatalf("stats calls = %d, want 0", stats.calls)
	}
}

func TestStatsHandlerLookupUnavailable(t *testing.T) {
	links := &fakeStatsLinkGetter{
		err: fmt.Errorf("connect postgres password=super-secret: %w", link.ErrUnavailable),
	}
	stats := &fakeStatsRepository{}

	rec := serveStats(t, links, stats, "abc123",
		"?from=2026-12-01T00:00:00Z&to=2026-12-02T00:00:00Z")

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); got != "application/problem+json" {
		t.Fatalf("Content-Type = %q, want application/problem+json", got)
	}
	problem := decodeProblem(t, rec)
	if problem.Title != "service unavailable" || problem.Detail != "dependency unavailable" {
		t.Fatalf("problem = %+v, want service unavailable/dependency unavailable", problem)
	}
	if strings.Contains(rec.Body.String(), "super-secret") {
		t.Fatalf("response leaks internal error: %s", rec.Body.String())
	}
	if stats.calls != 0 {
		t.Fatalf("stats calls = %d, want 0", stats.calls)
	}
}

func TestStatsHandlerExpiredAndDisabled(t *testing.T) {
	past := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tests := []struct {
		name string
		link link.Link
	}{
		{name: "expired", link: link.Link{Code: "abc123", ExpiresAt: &past}},
		{name: "disabled", link: link.Link{Code: "abc123", Disabled: true}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			links := &fakeStatsLinkGetter{result: tt.link}
			stats := &fakeStatsRepository{result: analytics.Stats{TotalClicks: 3}}
			rec := serveStats(t, links, stats, "abc123",
				"?from=2026-12-01T00:00:00Z&to=2026-12-02T00:00:00Z")

			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200; body = %q", rec.Code, rec.Body.String())
			}
			if stats.calls != 1 {
				t.Fatalf("stats calls = %d, want 1", stats.calls)
			}
		})
	}
}

func TestStatsHandlerUnavailable(t *testing.T) {
	links := &fakeStatsLinkGetter{result: link.Link{Code: "abc123"}}
	stats := &fakeStatsRepository{
		err: fmt.Errorf("%w: secret backend detail", analytics.ErrStatsUnavailable),
	}

	rec := serveStats(t, links, stats, "abc123",
		"?from=2026-12-01T00:00:00Z&to=2026-12-02T00:00:00Z")

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); got != "application/problem+json" {
		t.Fatalf("Content-Type = %q, want application/problem+json", got)
	}
	if strings.Contains(rec.Body.String(), "secret backend detail") {
		t.Fatalf("response exposes internal error: %q", rec.Body.String())
	}
}

func TestStatsHandlerEmptySeries(t *testing.T) {
	links := &fakeStatsLinkGetter{result: link.Link{Code: "abc123"}}
	stats := &fakeStatsRepository{}

	rec := serveStats(t, links, stats, "abc123",
		"?from=2026-12-01T00:00:00Z&to=2026-12-02T00:00:00Z")

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	var response StatsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if response.Series == nil || len(response.Series) != 0 {
		t.Fatalf("series = %#v, want non-nil empty", response.Series)
	}
	if response.TopReferers == nil || len(response.TopReferers) != 0 {
		t.Fatalf("top_referers = %#v, want non-nil empty", response.TopReferers)
	}
	if response.Devices == nil {
		t.Fatal("devices = nil, want map with 4 keys")
	}
	for _, device := range []string{"mobile", "desktop", "tablet", "other"} {
		if clicks, ok := response.Devices[device]; !ok || clicks != 0 {
			t.Fatalf("devices[%q] = %d/%v, want 0/true", device, clicks, ok)
		}
	}
	if len(response.Devices) != 4 {
		t.Fatalf("devices = %#v, want exactly 4 keys", response.Devices)
	}
	if response.TotalClicks != 0 || response.UniqueVisitors != 0 {
		t.Fatalf("totals = %d/%d, want 0/0", response.TotalClicks, response.UniqueVisitors)
	}
}

func TestStatsHandlerApproximate(t *testing.T) {
	tests := []struct {
		name        string
		from        string
		to          string
		approximate bool
	}{
		{
			name:        "true from result on short range",
			from:        "2026-12-01T10:00:00Z",
			to:          "2026-12-01T11:00:00Z",
			approximate: true,
		},
		{
			name:        "false from result on long range",
			from:        "2026-11-20T00:00:00Z",
			to:          "2026-11-28T00:00:00Z",
			approximate: false,
		},
		{
			name:        "over 7 days",
			from:        "2026-11-20T00:00:00Z",
			to:          "2026-11-28T00:00:00Z",
			approximate: true,
		},
		{
			name:        "7 days or less",
			from:        "2026-11-20T00:00:00Z",
			to:          "2026-11-27T00:00:00Z",
			approximate: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			links := &fakeStatsLinkGetter{result: link.Link{Code: "abc123"}}
			stats := &fakeStatsRepository{
				result: analytics.Stats{Approximate: tt.approximate},
			}
			rec := serveStats(t, links, stats, "abc123",
				"?from="+tt.from+"&to="+tt.to)

			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200", rec.Code)
			}
			var response StatsResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if response.Approximate != tt.approximate {
				t.Fatalf("approximate = %v, want %v", response.Approximate, tt.approximate)
			}
		})
	}
}

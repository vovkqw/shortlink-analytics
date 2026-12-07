package observability

import (
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
)

func gatherNames(t *testing.T, gatherer prometheus.Gatherer) map[string]bool {
	t.Helper()

	families, err := gatherer.Gather()
	if err != nil {
		t.Fatalf("Gather() error = %v", err)
	}

	names := make(map[string]bool, len(families))
	for _, family := range families {
		names[family.GetName()] = true
	}
	return names
}

func gatherFamilies(t *testing.T, gatherer prometheus.Gatherer) map[string]*dto.MetricFamily {
	t.Helper()

	families, err := gatherer.Gather()
	if err != nil {
		t.Fatalf("Gather() error = %v", err)
	}

	byName := make(map[string]*dto.MetricFamily, len(families))
	for _, family := range families {
		byName[family.GetName()] = family
	}
	return byName
}

func TestNewRegistry(t *testing.T) {
	reg := NewRegistry("v1.2.3")
	families := gatherFamilies(t, reg)

	buildInfo, ok := families["build_info"]
	if !ok {
		t.Fatal("registry does not contain build_info")
	}
	if len(buildInfo.GetMetric()) != 1 {
		t.Fatalf("build_info has %d metrics, want 1", len(buildInfo.GetMetric()))
	}
	metric := buildInfo.GetMetric()[0]
	if got := metric.GetGauge().GetValue(); got != 1 {
		t.Fatalf("build_info value = %v, want 1", got)
	}

	labels := make(map[string]string, len(metric.GetLabel()))
	for _, label := range metric.GetLabel() {
		labels[label.GetName()] = label.GetValue()
	}
	if labels["version"] != "v1.2.3" {
		t.Fatalf("build_info version = %q, want v1.2.3", labels["version"])
	}
	if labels["go_version"] != runtime.Version() {
		t.Fatalf("build_info go_version = %q, want %s", labels["go_version"], runtime.Version())
	}

	var hasGo, hasProcess bool
	for name := range families {
		hasGo = hasGo || strings.HasPrefix(name, "go_")
		hasProcess = hasProcess || strings.HasPrefix(name, "process_")
	}
	if !hasGo {
		t.Fatal("registry does not contain go_* metrics")
	}
	if !hasProcess {
		t.Fatal("registry does not contain process_* metrics")
	}
}

func TestNewRegistryIndependentRegistries(t *testing.T) {
	first := NewRegistry("v1")
	second := NewRegistry("v2")

	firstBuild := gatherFamilies(t, first)["build_info"]
	secondBuild := gatherFamilies(t, second)["build_info"]
	if firstBuild == nil || secondBuild == nil {
		t.Fatal("one of the registries does not contain build_info")
	}

	firstLabels := make(map[string]string)
	for _, label := range firstBuild.GetMetric()[0].GetLabel() {
		firstLabels[label.GetName()] = label.GetValue()
	}
	secondLabels := make(map[string]string)
	for _, label := range secondBuild.GetMetric()[0].GetLabel() {
		secondLabels[label.GetName()] = label.GetValue()
	}
	if firstLabels["version"] != "v1" || secondLabels["version"] != "v2" {
		t.Fatalf("independent registries have versions %q and %q", firstLabels["version"], secondLabels["version"])
	}
}

func TestNewRegistryDoesNotUseDefaultRegistry(t *testing.T) {
	NewRegistry("v1")

	if names := gatherNames(t, prometheus.DefaultGatherer); names["build_info"] {
		t.Fatal("default registry unexpectedly contains build_info")
	}
}

func TestNewHTTPMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	metrics := NewHTTPMetrics(reg)

	metrics.Observe("GET", "/r/{code}", 302, 50*time.Millisecond)
	metrics.Observe("GET", "/r/{code}", 302, 150*time.Millisecond)
	metrics.Observe("POST", "/api/v1/links", 201, 2*time.Millisecond)

	if got := testutil.ToFloat64(metrics.Requests.WithLabelValues("GET", "/r/{code}", "302")); got != 2 {
		t.Fatalf("GET /r/{code} 302 count = %v, want 2", got)
	}
	if got := testutil.ToFloat64(metrics.Requests.WithLabelValues("POST", "/api/v1/links", "201")); got != 1 {
		t.Fatalf("POST /api/v1/links 201 count = %v, want 1", got)
	}
	if got := testutil.ToFloat64(metrics.LinkCreatedTotal); got != 0 {
		t.Fatalf("link_created_total = %v, want 0 before a successful create", got)
	}

	families := gatherFamilies(t, reg)
	if _, ok := families["link_created_total"]; !ok {
		t.Fatal("registry does not contain link_created_total")
	}
	requests, ok := families["http_requests_total"]
	if !ok {
		t.Fatal("registry does not contain http_requests_total")
	}
	requestLabels := make(map[string]bool)
	for _, metric := range requests.GetMetric() {
		labels := make(map[string]string)
		for _, label := range metric.GetLabel() {
			labels[label.GetName()] = label.GetValue()
		}
		requestLabels[labels["method"]+" "+labels["route"]+" "+labels["status"]] = true
	}
	for _, want := range []string{
		"GET /r/{code} 302",
		"POST /api/v1/links 201",
	} {
		if !requestLabels[want] {
			t.Fatalf("http_requests_total does not contain labels %q", want)
		}
	}

	duration, ok := families["http_request_duration_seconds"]
	if !ok {
		t.Fatal("registry does not contain http_request_duration_seconds")
	}
	if len(duration.GetMetric()) != 2 {
		t.Fatalf("http_request_duration_seconds has %d routes, want 2", len(duration.GetMetric()))
	}
	for _, metric := range duration.GetMetric() {
		labels := make(map[string]string)
		for _, label := range metric.GetLabel() {
			labels[label.GetName()] = label.GetValue()
		}

		histogram := metric.GetHistogram()
		buckets := histogram.GetBucket()
		wantBuckets := []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1}
		if len(buckets) < len(wantBuckets) {
			t.Fatalf("route %q has %d buckets, want at least %d", labels["route"], len(buckets), len(wantBuckets))
		}
		for i, want := range wantBuckets {
			if got := buckets[i].GetUpperBound(); got != want {
				t.Fatalf("route %q bucket %d = %v, want %v", labels["route"], i, got, want)
			}
		}

		switch labels["route"] {
		case "/r/{code}":
			if got := histogram.GetSampleCount(); got != 2 {
				t.Fatalf("route /r/{code} sample count = %d, want 2", got)
			}
		case "/api/v1/links":
			if got := histogram.GetSampleCount(); got != 1 {
				t.Fatalf("route /api/v1/links sample count = %d, want 1", got)
			}
		default:
			t.Fatalf("unexpected route label %q", labels["route"])
		}
	}
}

func TestHTTPMetricsStatsRequests(t *testing.T) {
	reg := prometheus.NewRegistry()
	metrics := NewHTTPMetrics(reg)

	family, ok := gatherFamilies(t, reg)["stats_requests_total"]
	if !ok {
		t.Fatal("registry does not contain stats_requests_total")
	}
	if got := len(family.GetMetric()); got != 2 {
		t.Fatalf("stats_requests_total series = %d, want 2", got)
	}
	for _, metric := range family.GetMetric() {
		group := ""
		for _, label := range metric.GetLabel() {
			if label.GetName() == "group" {
				group = label.GetValue()
			}
		}
		if group != "hour" && group != "day" {
			t.Fatalf("unexpected stats_requests_total group %q", group)
		}
		if got := metric.GetCounter().GetValue(); got != 0 {
			t.Fatalf("stats_requests_total{group=%q} = %v, want 0", group, got)
		}
	}

	metrics.StatsRequest("hour")
	metrics.StatsRequest("hour")
	metrics.StatsRequest("day")

	if got := testutil.ToFloat64(metrics.StatsRequests.WithLabelValues("hour")); got != 2 {
		t.Fatalf("stats_requests_total{group=hour} = %v, want 2", got)
	}
	if got := testutil.ToFloat64(metrics.StatsRequests.WithLabelValues("day")); got != 1 {
		t.Fatalf("stats_requests_total{group=day} = %v, want 1", got)
	}
}

func TestHTTPMetricsRateLimited(t *testing.T) {
	reg := prometheus.NewRegistry()
	metrics := NewHTTPMetrics(reg)

	metrics.RateLimited("create")
	metrics.RateLimited("create")
	metrics.RateLimited("redirect")

	if got := testutil.ToFloat64(metrics.RateLimitTotal.WithLabelValues("create")); got != 2 {
		t.Fatalf("rate_limited_total{route=create} = %v, want 2", got)
	}
	if got := testutil.ToFloat64(metrics.RateLimitTotal.WithLabelValues("redirect")); got != 1 {
		t.Fatalf("rate_limited_total{route=redirect} = %v, want 1", got)
	}

	family, ok := gatherFamilies(t, reg)["rate_limited_total"]
	if !ok {
		t.Fatal("registry does not contain rate_limited_total")
	}
	if len(family.GetMetric()) != 2 {
		t.Fatalf("rate_limited_total has %d label sets, want 2", len(family.GetMetric()))
	}
	labels := make(map[string]string)
	for _, metric := range family.GetMetric() {
		var route string
		for _, label := range metric.GetLabel() {
			if label.GetName() == "route" {
				route = label.GetValue()
			}
		}
		if route == "" {
			t.Fatal("rate_limited_total metric has no route label")
		}
		labels[route] = route
	}
	for _, route := range []string{"create", "redirect"} {
		if labels[route] != route {
			t.Fatalf("rate_limited_total does not contain route %q", route)
		}
	}
}

func TestNewCacheMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	metrics := NewCacheMetrics(reg)

	metrics.Hits.Inc()
	metrics.Misses.Inc()
	metrics.Misses.Inc()
	metrics.Errors.WithLabelValues("get").Inc()
	metrics.Errors.WithLabelValues("set").Inc()
	metrics.Errors.WithLabelValues("del").Inc()

	if got := testutil.ToFloat64(metrics.Hits); got != 1 {
		t.Fatalf("cache_hits_total = %v, want 1", got)
	}
	if got := testutil.ToFloat64(metrics.Misses); got != 2 {
		t.Fatalf("cache_misses_total = %v, want 2", got)
	}
	for _, op := range []string{"get", "set", "del"} {
		if got := testutil.ToFloat64(metrics.Errors.WithLabelValues(op)); got != 1 {
			t.Fatalf("cache_errors_total{op=%q} = %v, want 1", op, got)
		}
	}

	names := gatherNames(t, reg)
	for _, name := range []string{"cache_hits_total", "cache_misses_total", "cache_errors_total"} {
		if !names[name] {
			t.Fatalf("registry does not contain %s", name)
		}
	}
}

func TestNewCacheMetricsRedirects(t *testing.T) {
	reg := prometheus.NewRegistry()
	metrics := NewCacheMetrics(reg)

	family, ok := gatherFamilies(t, reg)["redirects_total"]
	if !ok {
		t.Fatal("registry does not contain redirects_total")
	}
	if got := len(family.GetMetric()); got != 5 {
		t.Fatalf("redirects_total series = %d, want 5", got)
	}

	seen := make(map[string]bool, 5)
	for _, metric := range family.GetMetric() {
		result := ""
		for _, label := range metric.GetLabel() {
			if label.GetName() == "result" {
				result = label.GetValue()
			}
		}
		if result == "" {
			t.Fatal("redirects_total metric has no result label")
		}
		if got := metric.GetCounter().GetValue(); got != 0 {
			t.Fatalf("redirects_total{result=%q} = %v, want 0", result, got)
		}
		seen[result] = true
	}
	for _, result := range []string{"hit_cache", "hit_db", "not_found", "expired", "error"} {
		if !seen[result] {
			t.Fatalf("redirects_total does not contain result %q", result)
		}
	}

	metrics.Redirect("hit_cache")
	if got := testutil.ToFloat64(metrics.Redirects.WithLabelValues("hit_cache")); got != 1 {
		t.Fatalf("redirects_total{result=hit_cache} = %v, want 1", got)
	}
}

func TestNewCacheMetricsIndependentRegistries(t *testing.T) {
	firstReg := prometheus.NewRegistry()
	secondReg := prometheus.NewRegistry()
	first := NewCacheMetrics(firstReg)
	second := NewCacheMetrics(secondReg)

	first.Hits.Inc()
	second.Hits.Add(2)

	if got := testutil.ToFloat64(first.Hits); got != 1 {
		t.Fatalf("first cache_hits_total = %v, want 1", got)
	}
	if got := testutil.ToFloat64(second.Hits); got != 2 {
		t.Fatalf("second cache_hits_total = %v, want 2", got)
	}
}

func TestNewCacheMetricsDoesNotUseDefaultRegistry(t *testing.T) {
	reg := prometheus.NewRegistry()
	metrics := NewCacheMetrics(reg)
	metrics.Hits.Inc()

	names := gatherNames(t, prometheus.DefaultGatherer)
	for _, name := range []string{"cache_hits_total", "cache_misses_total", "cache_errors_total"} {
		if names[name] {
			t.Fatalf("default registry unexpectedly contains %s", name)
		}
	}
}

func TestNewProducerMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	metrics := NewProducerMetrics(reg)

	metrics.IncProduced()
	metrics.IncProduced()
	metrics.AddDropped("buffer_full", 1)
	metrics.AddDropped("write_error", 3)
	metrics.AddDropped("write_error", 0)
	metrics.AddDropped("write_error", -2)
	metrics.IncError()

	if got := testutil.ToFloat64(metrics.ProducedTotal); got != 2 {
		t.Fatalf("clicks_produced_total = %v, want 2", got)
	}
	if got := testutil.ToFloat64(metrics.DroppedTotal.WithLabelValues("buffer_full")); got != 1 {
		t.Fatalf("clicks_produced_dropped_total{reason=buffer_full} = %v, want 1", got)
	}
	if got := testutil.ToFloat64(metrics.DroppedTotal.WithLabelValues("write_error")); got != 3 {
		t.Fatalf("clicks_produced_dropped_total{reason=write_error} = %v, want 3", got)
	}
	if got := testutil.ToFloat64(metrics.ErrorsTotal); got != 1 {
		t.Fatalf("clicks_produced_errors_total = %v, want 1", got)
	}

	names := gatherNames(t, reg)
	for _, name := range []string{
		"clicks_produced_total",
		"clicks_produced_dropped_total",
		"clicks_produced_errors_total",
	} {
		if !names[name] {
			t.Fatalf("registry does not contain %s", name)
		}
	}
}

func TestNewProducerMetricsPreinitializesDroppedReasons(t *testing.T) {
	reg := prometheus.NewRegistry()
	NewProducerMetrics(reg)

	family, ok := gatherFamilies(t, reg)["clicks_produced_dropped_total"]
	if !ok {
		t.Fatal("registry does not contain clicks_produced_dropped_total")
	}
	if got := len(family.GetMetric()); got != 4 {
		t.Fatalf("clicks_produced_dropped_total series = %d, want 4", got)
	}

	seen := make(map[string]bool, 4)
	for _, metric := range family.GetMetric() {
		var reason string
		for _, label := range metric.GetLabel() {
			if label.GetName() == "reason" {
				reason = label.GetValue()
			}
		}
		if reason == "" {
			t.Fatal("clicks_produced_dropped_total metric has no reason label")
		}
		if got := metric.GetCounter().GetValue(); got != 0 {
			t.Fatalf("clicks_produced_dropped_total{reason=%q} = %v, want 0", reason, got)
		}
		seen[reason] = true
	}
	for _, reason := range []string{"buffer_full", "write_error", "shutdown", "marshal_error"} {
		if !seen[reason] {
			t.Fatalf("clicks_produced_dropped_total does not contain reason %q", reason)
		}
	}
}

func TestNewProducerMetricsDoesNotUseDefaultRegistry(t *testing.T) {
	reg := prometheus.NewRegistry()
	metrics := NewProducerMetrics(reg)
	metrics.IncProduced()

	names := gatherNames(t, prometheus.DefaultGatherer)
	for _, name := range []string{
		"clicks_produced_total",
		"clicks_produced_dropped_total",
		"clicks_produced_errors_total",
	} {
		if names[name] {
			t.Fatalf("default registry unexpectedly contains %s", name)
		}
	}
}

func TestNewConsumerMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	metrics := NewConsumerMetrics(reg)

	metrics.AddConsumed(3)
	metrics.AddConsumed(7)
	metrics.AddConsumed(0)
	metrics.AddConsumed(-1)
	metrics.ObserveBatchSize(100)
	metrics.ObserveBatchSize(0)
	metrics.ObserveBatchSize(-5)
	metrics.AddDedupSkipped()
	metrics.AddDedupSkipped()
	metrics.AddDedupError()
	metrics.AddPoison()
	metrics.AddPoison()
	metrics.AddInsertError()

	if got := testutil.ToFloat64(metrics.ConsumedTotal); got != 10 {
		t.Fatalf("clicks_consumed_total = %v, want 10", got)
	}
	if got := testutil.ToFloat64(metrics.DedupSkippedTotal); got != 2 {
		t.Fatalf("clicks_dedup_skipped_total = %v, want 2", got)
	}
	if got := testutil.ToFloat64(metrics.DedupErrorsTotal); got != 1 {
		t.Fatalf("dedup_errors_total = %v, want 1", got)
	}
	if got := testutil.ToFloat64(metrics.PoisonTotal); got != 2 {
		t.Fatalf("clicks_poison_total = %v, want 2", got)
	}
	if got := testutil.ToFloat64(metrics.InsertErrorsTotal); got != 1 {
		t.Fatalf("ch_insert_errors_total = %v, want 1", got)
	}
	if got := testutil.CollectAndCount(metrics.BatchSize); got != 1 {
		t.Fatalf("ch_insert_batch_size metric count = %d, want 1", got)
	}

	names := gatherNames(t, reg)
	for _, name := range []string{
		"clicks_consumed_total",
		"ch_insert_batch_size",
		"clicks_dedup_skipped_total",
		"dedup_errors_total",
		"clicks_poison_total",
		"ch_insert_errors_total",
	} {
		if !names[name] {
			t.Fatalf("registry does not contain %s", name)
		}
	}

	family := gatherFamilies(t, reg)["ch_insert_batch_size"]
	if len(family.GetMetric()) != 1 {
		t.Fatalf("ch_insert_batch_size has %d metrics, want 1", len(family.GetMetric()))
	}
	histogram := family.GetMetric()[0].GetHistogram()
	if got := histogram.GetSampleCount(); got != 1 {
		t.Fatalf("ch_insert_batch_size sample count = %d, want 1", got)
	}
	if got := histogram.GetSampleSum(); got != 100 {
		t.Fatalf("ch_insert_batch_size sample sum = %v, want 100", got)
	}
}

func TestNewConsumerMetricsDoesNotUseDefaultRegistry(t *testing.T) {
	reg := prometheus.NewRegistry()
	metrics := NewConsumerMetrics(reg)
	metrics.AddConsumed(1)

	names := gatherNames(t, prometheus.DefaultGatherer)
	for _, name := range []string{
		"clicks_consumed_total",
		"ch_insert_batch_size",
		"clicks_dedup_skipped_total",
		"dedup_errors_total",
		"clicks_poison_total",
		"ch_insert_errors_total",
	} {
		if names[name] {
			t.Fatalf("default registry unexpectedly contains %s", name)
		}
	}
}

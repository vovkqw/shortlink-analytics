package observability

import (
	"runtime"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// NewRegistry returns a Prometheus registry with build, Go and process collectors.
func NewRegistry(version string) *prometheus.Registry {
	reg := prometheus.NewRegistry()

	buildInfo := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "build_info",
		Help: "Build information.",
		ConstLabels: prometheus.Labels{
			"version":    version,
			"go_version": runtime.Version(),
		},
	})
	buildInfo.Set(1)

	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		buildInfo,
	)

	return reg
}

// HTTPMetrics contains HTTP request counters and duration histograms.
type HTTPMetrics struct {
	Requests         *prometheus.CounterVec
	LinkCreatedTotal prometheus.Counter
	StatsRequests    *prometheus.CounterVec
	Duration         *prometheus.HistogramVec
	RateLimitTotal   *prometheus.CounterVec
}

// NewHTTPMetrics registers HTTP metrics with reg.
func NewHTTPMetrics(reg prometheus.Registerer) *HTTPMetrics {
	factory := promauto.With(reg)

	statsRequests := factory.NewCounterVec(prometheus.CounterOpts{
		Name: "stats_requests_total",
		Help: "Total number of stats requests by group.",
	}, []string{"group"})
	for _, group := range []string{"hour", "day"} {
		statsRequests.WithLabelValues(group)
	}

	return &HTTPMetrics{
		Requests: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "http_requests_total",
			Help: "Total number of HTTP requests.",
		}, []string{"method", "route", "status"}),
		LinkCreatedTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "link_created_total",
			Help: "Total number of successfully created short links.",
		}),
		StatsRequests: statsRequests,
		Duration: factory.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "http_request_duration_seconds",
			Help:    "HTTP request duration in seconds.",
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1},
		}, []string{"route"}),
		RateLimitTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "rate_limited_total",
			Help: "Total number of rate-limited HTTP requests.",
		}, []string{"route"}),
	}
}

// Observe records one HTTP request.
func (m *HTTPMetrics) Observe(method, route string, status int, d time.Duration) {
	m.Requests.WithLabelValues(method, route, strconv.Itoa(status)).Inc()
	m.Duration.WithLabelValues(route).Observe(d.Seconds())
}

// LinkCreated records one successfully created short link.
func (m *HTTPMetrics) LinkCreated() {
	m.LinkCreatedTotal.Inc()
}

// StatsRequest records one stats request for a valid group.
func (m *HTTPMetrics) StatsRequest(group string) {
	if m == nil || m.StatsRequests == nil {
		return
	}
	m.StatsRequests.WithLabelValues(group).Inc()
}

// RateLimited records one rate-limited request.
func (m *HTTPMetrics) RateLimited(route string) {
	m.RateLimitTotal.WithLabelValues(route).Inc()
}

// CacheMetrics contains cache hit, miss and error counters.
type CacheMetrics struct {
	Hits      prometheus.Counter
	Misses    prometheus.Counter
	Errors    *prometheus.CounterVec
	Redirects *prometheus.CounterVec
}

// NewCacheMetrics registers cache metrics with reg.
func NewCacheMetrics(reg prometheus.Registerer) *CacheMetrics {
	factory := promauto.With(reg)

	redirects := factory.NewCounterVec(prometheus.CounterOpts{
		Name: "redirects_total",
		Help: "Total number of redirects by result.",
	}, []string{"result"})
	for _, result := range []string{"hit_cache", "hit_db", "not_found", "expired", "error"} {
		redirects.WithLabelValues(result)
	}

	return &CacheMetrics{
		Hits: factory.NewCounter(prometheus.CounterOpts{
			Name: "cache_hits_total",
			Help: "Total number of cache hits.",
		}),
		Misses: factory.NewCounter(prometheus.CounterOpts{
			Name: "cache_misses_total",
			Help: "Total number of cache misses.",
		}),
		Errors: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "cache_errors_total",
			Help: "Total number of cache errors by operation.",
		}, []string{"op"}),
		Redirects: redirects,
	}
}

// Redirect records one redirect result.
func (m *CacheMetrics) Redirect(result string) {
	if m == nil || m.Redirects == nil {
		return
	}
	m.Redirects.WithLabelValues(result).Inc()
}

// ProducerMetrics contains click producer counters.
type ProducerMetrics struct {
	ProducedTotal prometheus.Counter
	DroppedTotal  *prometheus.CounterVec
	ErrorsTotal   prometheus.Counter
}

// NewProducerMetrics registers producer metrics with reg.
func NewProducerMetrics(reg prometheus.Registerer) *ProducerMetrics {
	factory := promauto.With(reg)

	metrics := &ProducerMetrics{
		ProducedTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "clicks_produced_total",
			Help: "Total number of click events produced.",
		}),
		DroppedTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "clicks_produced_dropped_total",
			Help: "Total number of dropped click events by reason.",
		}, []string{"reason"}),
		ErrorsTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "clicks_produced_errors_total",
			Help: "Total number of click producer errors.",
		}),
	}

	for _, reason := range []string{"buffer_full", "write_error", "shutdown", "marshal_error"} {
		metrics.DroppedTotal.WithLabelValues(reason)
	}

	return metrics
}

// IncProduced increments the produced click counter.
func (m *ProducerMetrics) IncProduced() {
	m.ProducedTotal.Inc()
}

// AddDropped adds dropped click events for the given reason.
func (m *ProducerMetrics) AddDropped(reason string, count int) {
	if count <= 0 {
		return
	}
	m.DroppedTotal.WithLabelValues(reason).Add(float64(count))
}

// IncError increments the producer error counter.
func (m *ProducerMetrics) IncError() {
	m.ErrorsTotal.Inc()
}

// ConsumerMetrics contains Kafka consumer counters and batch sizes.
type ConsumerMetrics struct {
	ConsumedTotal     prometheus.Counter
	BatchSize         prometheus.Histogram
	DedupSkippedTotal prometheus.Counter
	DedupErrorsTotal  prometheus.Counter
	PoisonTotal       prometheus.Counter
	InsertErrorsTotal prometheus.Counter
}

// NewConsumerMetrics registers consumer metrics with reg.
func NewConsumerMetrics(reg prometheus.Registerer) *ConsumerMetrics {
	factory := promauto.With(reg)

	return &ConsumerMetrics{
		ConsumedTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "clicks_consumed_total",
			Help: "Total number of click events consumed.",
		}),
		BatchSize: factory.NewHistogram(prometheus.HistogramOpts{
			Name:    "ch_insert_batch_size",
			Help:    "ClickHouse insert batch size.",
			Buckets: []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000},
		}),
		DedupSkippedTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "clicks_dedup_skipped_total",
			Help: "Total number of click events skipped by deduplication.",
		}),
		DedupErrorsTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "dedup_errors_total",
			Help: "Total number of deduplication errors.",
		}),
		PoisonTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "clicks_poison_total",
			Help: "Total number of poison click messages.",
		}),
		InsertErrorsTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "ch_insert_errors_total",
			Help: "Total number of ClickHouse insert errors.",
		}),
	}
}

// AddConsumed adds consumed click events.
func (m *ConsumerMetrics) AddConsumed(n int) {
	if n <= 0 {
		return
	}
	m.ConsumedTotal.Add(float64(n))
}

// ObserveBatchSize records a click insert batch size.
func (m *ConsumerMetrics) ObserveBatchSize(size int) {
	if size <= 0 {
		return
	}
	m.BatchSize.Observe(float64(size))
}

// AddDedupSkipped increments the skipped deduplication counter.
func (m *ConsumerMetrics) AddDedupSkipped() {
	m.DedupSkippedTotal.Inc()
}

// AddDedupError increments the deduplication error counter.
func (m *ConsumerMetrics) AddDedupError() {
	m.DedupErrorsTotal.Inc()
}

// AddPoison increments the poison message counter.
func (m *ConsumerMetrics) AddPoison() {
	m.PoisonTotal.Inc()
}

// AddInsertError increments the ClickHouse insert error counter.
func (m *ConsumerMetrics) AddInsertError() {
	m.InsertErrorsTotal.Inc()
}

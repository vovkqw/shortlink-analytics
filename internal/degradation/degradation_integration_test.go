//go:build integration

package degradation

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/vovkqw/shortlink-analytics/internal/analytics"
	"github.com/vovkqw/shortlink-analytics/internal/events"
	"github.com/vovkqw/shortlink-analytics/internal/observability"
)

type unavailableStats struct{}

func (unavailableStats) Stats(context.Context, string, time.Time, time.Time, string) (analytics.Stats, error) {
	return analytics.Stats{}, analytics.ErrStatsUnavailable
}

func TestKafkaUnavailable(t *testing.T) {
	producerMetrics := observability.NewProducerMetrics(prometheus.NewRegistry())
	producer := events.NewProducer(events.ProducerConfig{
		Brokers:       []string{"127.0.0.1:1"},
		Topic:         "degradation.kafka.unavailable",
		Batch:         1,
		FlushInterval: 10 * time.Millisecond,
	}, producerMetrics, slog.New(slog.NewTextHandler(io.Discard, nil)))

	h := newHarness(t, withPublisher(producer), withProducer(producer))
	code := h.createLink(t)

	status, _ := h.redirect(t, code)
	if status != http.StatusFound {
		t.Fatalf("redirect status = %d, want 302", status)
	}

	eventually(t, 10*time.Second, 50*time.Millisecond, "kafka drop metric", func() error {
		dropped := testutil.ToFloat64(producerMetrics.DroppedTotal.WithLabelValues("write_error"))
		if dropped <= 0 {
			return &metricError{name: "clicks_produced_dropped_total{reason=write_error}", value: dropped}
		}
		return nil
	})

	status, body, _ := h.request(t, http.MethodPost, "/api/v1/links",
		[]byte(fmt.Sprintf(`{"url":"https://example.com/kafka-create-%s"}`, code)))
	if status != http.StatusCreated {
		t.Fatalf("create status = %d, want 201; body = %s", status, body)
	}

	status, body = h.readyz(t)
	if status != http.StatusOK {
		t.Fatalf("readyz status = %d, want 200; body = %s", status, body)
	}
}

func TestRedisUnavailable(t *testing.T) {
	h := newHarness(t)
	code := h.createLink(t)

	stopContainer(t, degradationRedis)

	started := time.Now()
	status, _ := h.redirect(t, code)
	elapsed := time.Since(started)
	if status != http.StatusFound {
		t.Fatalf("redirect status = %d, want 302", status)
	}
	if elapsed >= time.Second {
		t.Fatalf("redirect with Redis down took %s, want < 1s", elapsed)
	}

	status, body, _ := h.request(t, http.MethodPost, "/api/v1/links",
		[]byte(fmt.Sprintf(`{"url":"https://example.com/redis-create-%s"}`, code)))
	if status != http.StatusCreated {
		t.Fatalf("create status = %d, want 201; body = %s", status, body)
	}

	eventually(t, 5*time.Second, 25*time.Millisecond, "cache get error metric", func() error {
		errors := testutil.ToFloat64(h.cacheMetrics.Errors.WithLabelValues("get"))
		if errors <= 0 {
			return &metricError{name: `cache_errors_total{op="get"}`, value: errors}
		}
		return nil
	})

	eventually(t, 5*time.Second, 50*time.Millisecond, "readyz redis down", func() error {
		status, body := h.readyz(t)
		if status != http.StatusServiceUnavailable {
			return &statusError{status: status, want: http.StatusServiceUnavailable}
		}
		if !strings.Contains(string(body), `"redis":"down"`) {
			return &bodyError{body: string(body)}
		}
		return nil
	})

	status, body = h.healthz(t)
	if status != http.StatusOK {
		t.Fatalf("healthz status = %d, want 200; body = %s", status, body)
	}

	startContainer(t, degradationRedis)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	endpoint, endpointErr := degradationRedis.PortEndpoint(ctx, "6379/tcp", "")
	cancel()
	if endpointErr != nil {
		t.Fatalf("redis endpoint after restart: %v", endpointErr)
	}
	setRedisAddr(endpoint)
	eventually(t, 10*time.Second, 100*time.Millisecond, "readyz redis recovered", func() error {
		status, _ := h.readyz(t)
		if status != http.StatusOK {
			return &statusError{status: status, want: http.StatusOK}
		}
		return nil
	})
}

func TestClickHouseUnavailable(t *testing.T) {
	h := newHarness(t, withStats(unavailableStats{}))
	code := h.createLink(t)

	status, _ := h.redirect(t, code)
	if status != http.StatusFound {
		t.Fatalf("redirect status = %d, want 302", status)
	}

	status, body, _ := h.request(t, http.MethodPost, "/api/v1/links",
		[]byte(fmt.Sprintf(`{"url":"https://example.com/ch-create-%s"}`, code)))
	if status != http.StatusCreated {
		t.Fatalf("create status = %d, want 201; body = %s", status, body)
	}

	status, body, headers := h.request(t, http.MethodGet, "/api/v1/links/"+code+"/stats", nil)
	if status != http.StatusServiceUnavailable {
		t.Fatalf("stats status = %d, want 503; body = %s", status, body)
	}
	if got := headers.Get("Content-Type"); got != "application/problem+json" {
		t.Fatalf("stats Content-Type = %q, want application/problem+json", got)
	}
	if !strings.Contains(string(body), `"detail":"stats unavailable"`) {
		t.Fatalf("stats body = %s, want stats unavailable detail", body)
	}

	status, body = h.readyz(t)
	if status != http.StatusOK {
		t.Fatalf("readyz status = %d, want 200; body = %s", status, body)
	}
}

func TestPostgresUnavailable(t *testing.T) {
	h := newHarness(t)
	uncachedCode := h.createLink(t)
	cachedCode := h.createLink(t)

	status, _ := h.redirect(t, cachedCode)
	if status != http.StatusFound {
		t.Fatalf("cached redirect status = %d, want 302", status)
	}
	eventually(t, 5*time.Second, 25*time.Millisecond, "link B cached", func() error {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, hit, err := h.cache.Get(ctx, cachedCode)
		if err != nil {
			return err
		}
		if !hit {
			return &bodyError{body: "cache miss for cached code"}
		}
		return nil
	})

	stopContainer(t, degradationPostgres)

	status, body, headers := h.request(t, http.MethodPost, "/api/v1/links",
		[]byte(fmt.Sprintf(`{"url":"https://example.com/pg-create-%s"}`, uncachedCode)))
	if status != http.StatusServiceUnavailable {
		t.Errorf("create status = %d, want 503; body = %s", status, body)
	}
	if got := headers.Get("Content-Type"); got != "application/problem+json" {
		t.Errorf("create Content-Type = %q, want application/problem+json", got)
	}

	status, _ = h.redirect(t, uncachedCode)
	if status != http.StatusServiceUnavailable {
		t.Fatalf("uncached redirect status = %d, want 503", status)
	}

	status, _ = h.redirect(t, cachedCode)
	if status != http.StatusFound {
		t.Fatalf("cached redirect status = %d, want 302", status)
	}

	status, body = h.getStats(t, uncachedCode)
	if status != http.StatusServiceUnavailable {
		t.Fatalf("stats status = %d, want 503; body = %s", status, body)
	}

	eventually(t, 5*time.Second, 50*time.Millisecond, "readyz postgres down", func() error {
		status, body := h.readyz(t)
		if status != http.StatusServiceUnavailable {
			return &statusError{status: status, want: http.StatusServiceUnavailable}
		}
		if !strings.Contains(string(body), `"postgres":"down"`) {
			return &bodyError{body: string(body)}
		}
		return nil
	})

	status, body = h.healthz(t)
	if status != http.StatusOK {
		t.Fatalf("healthz status = %d, want 200; body = %s", status, body)
	}

	startContainer(t, degradationPostgres)
	h.pool.Reset()
	eventually(t, 10*time.Second, 100*time.Millisecond, "postgres recovered", func() error {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := h.pool.Ping(ctx); err != nil {
			return err
		}
		status, _ := h.readyz(t)
		if status != http.StatusOK {
			return &statusError{status: status, want: http.StatusOK}
		}
		return nil
	})
}

type metricError struct {
	name  string
	value float64
}

func (e *metricError) Error() string {
	return fmt.Sprintf("%s = %v", e.name, e.value)
}

type statusError struct {
	status int
	want   int
}

func (e *statusError) Error() string {
	return fmt.Sprintf("status = %d, want %d", e.status, e.want)
}

type bodyError struct {
	body string
}

func (e *bodyError) Error() string {
	return "unexpected body: " + e.body
}

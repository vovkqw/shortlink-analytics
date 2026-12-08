//go:build integration

package degradation

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/logging"
	"github.com/testcontainers/testcontainers-go"
	"github.com/vovkqw/shortlink-analytics/internal/analytics"
	"github.com/vovkqw/shortlink-analytics/internal/api"
	"github.com/vovkqw/shortlink-analytics/internal/events"
	"github.com/vovkqw/shortlink-analytics/internal/health"
	"github.com/vovkqw/shortlink-analytics/internal/link"
	"github.com/vovkqw/shortlink-analytics/internal/observability"
	"github.com/vovkqw/shortlink-analytics/internal/redirect"
	storagepostgres "github.com/vovkqw/shortlink-analytics/internal/storage/postgres"
	"github.com/vovkqw/shortlink-analytics/internal/storage/redisx"
)

const (
	harnessAPIKey    = "degradation-api-key" //nolint:gosec // test-only API key
	harnessIPHashKey = "0123456789abcdef0123456789abcdef"
)

func newHarnessRedisClient() *redis.Client {
	logging.Disable()

	return redis.NewClient(&redis.Options{
		Addr:         currentRedisAddr(),
		ClientName:   "degradation-test",
		DialTimeout:  time.Second,
		ReadTimeout:  500 * time.Millisecond,
		WriteTimeout: 500 * time.Millisecond,
		PoolSize:     20,
		MaxRetries:   -1,
		Dialer: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{Timeout: time.Second}).DialContext(ctx, network, currentRedisAddr())
		},
	})
}

type redisPinger struct {
	client *redis.Client
}

func (p redisPinger) Ping(ctx context.Context) error {
	return p.client.Ping(ctx).Err()
}

type emptyStats struct{}

func (emptyStats) Stats(context.Context, string, time.Time, time.Time, string) (analytics.Stats, error) {
	return analytics.Stats{}, nil
}

type harness struct {
	t      *testing.T
	server *httptest.Server
	client *http.Client

	pool         *pgxpool.Pool
	redis        *redis.Client
	cache        *redisx.Cache
	cacheMetrics *observability.CacheMetrics
	linkRepo     *storagepostgres.LinkRepository
	producer     *events.Producer
	stats        api.StatsRepository
	publisher    api.Publisher
}

type harnessOption func(*harness)

func withStats(stats api.StatsRepository) harnessOption {
	return func(h *harness) {
		h.stats = stats
	}
}

func withPublisher(publisher api.Publisher) harnessOption {
	return func(h *harness) {
		h.publisher = publisher
	}
}

func withProducer(producer *events.Producer) harnessOption {
	return func(h *harness) {
		h.producer = producer
	}
}

func newHarness(t *testing.T, opts ...harnessOption) *harness {
	t.Helper()

	ctx := context.Background()
	pool, err := storagepostgres.New(ctx, degradationPostgresDSN)
	if err != nil {
		t.Fatalf("new postgres pool: %v", err)
	}

	eventually(t, 10*time.Second, 50*time.Millisecond, "postgres ready", func() error {
		pingCtx, pingCancel := context.WithTimeout(context.Background(), time.Second)
		defer pingCancel()
		return pool.Ping(pingCtx)
	})

	redisClient := newHarnessRedisClient()
	eventually(t, 10*time.Second, 50*time.Millisecond, "redis ready", func() error {
		pingCtx, pingCancel := context.WithTimeout(context.Background(), time.Second)
		defer pingCancel()
		return redisClient.Ping(pingCtx).Err()
	})
	flushCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	err = redisClient.FlushDB(flushCtx).Err()
	cancel()
	if err != nil {
		_ = redisClient.Close()
		pool.Close()
		t.Fatalf("flush redis: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	registry := observability.NewRegistry("degradation-test")
	cacheMetrics := observability.NewCacheMetrics(registry)
	httpMetrics := observability.NewHTTPMetrics(registry)
	cache := redisx.NewCache(redisClient)
	linkRepo := storagepostgres.NewLinkRepository(pool)
	linkSvc := link.NewService(linkRepo, 0, link.WithCache(cache))
	redirectSvc := redirect.NewService(linkRepo, cache, time.Minute, logger, cacheMetrics)

	h := &harness{
		t:            t,
		client:       &http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		pool:         pool,
		redis:        redisClient,
		cache:        cache,
		cacheMetrics: cacheMetrics,
		linkRepo:     linkRepo,
	}
	for _, opt := range opts {
		opt(h)
	}
	if h.stats == nil {
		h.stats = emptyStats{}
	}

	h.server = httptest.NewServer(api.NewRouter(api.Deps{
		Logger:        logger,
		Links:         linkSvc,
		Idempotency:   redisx.NewIdem(redisClient),
		LinkLookup:    linkSvc,
		Stats:         h.stats,
		Redirects:     redirectSvc,
		Publisher:     h.publisher,
		IPHashKey:     harnessIPHashKey,
		APIKey:        harnessAPIKey,
		PublicBaseURL: "http://degradation.test",
		Health:        func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) },
		Ready:         health.Readyz(pool, redisPinger{client: redisClient}),
		Metrics:       httpMetrics,
	}))

	t.Cleanup(func() {
		h.server.Close()
		if h.producer != nil {
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 3*time.Second)
			if err := h.producer.Close(closeCtx); err != nil {
				t.Errorf("cleanup: producer close: %v", err)
			}
			closeCancel()
		}
		h.pool.Close()
		if err := h.redis.Close(); err != nil {
			t.Errorf("cleanup: redis close: %v", err)
		}
	})
	return h
}

func (h *harness) createLink(t *testing.T) string {
	t.Helper()

	code, err := link.GenerateCode(10)
	if err != nil {
		t.Fatalf("generate link code: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := h.linkRepo.Create(ctx, link.Link{
		Code:      code,
		TargetURL: "https://example.com/" + code,
	}); err != nil {
		t.Fatalf("create link %q: %v", code, err)
	}
	return code
}

func (h *harness) request(t *testing.T, method, path string, body []byte) (int, []byte, http.Header) {
	t.Helper()

	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(t.Context(), method, h.server.URL+path, reader)
	if err != nil {
		t.Fatalf("build request %s %s: %v", method, path, err)
	}
	req.Header.Set("X-API-Key", harnessAPIKey)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := h.client.Do(req)
	if err != nil {
		t.Fatalf("request %s %s: %v", method, path, err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response %s %s: %v", method, path, err)
	}
	return resp.StatusCode, raw, resp.Header
}

func (h *harness) redirect(t *testing.T, code string) (int, []byte) {
	t.Helper()
	status, body, _ := h.request(t, http.MethodGet, "/r/"+code, nil)
	return status, body
}

func (h *harness) getStats(t *testing.T, code string) (int, []byte) {
	t.Helper()
	status, body, _ := h.request(t, http.MethodGet, "/api/v1/links/"+code+"/stats", nil)
	return status, body
}

func (h *harness) readyz(t *testing.T) (int, []byte) {
	t.Helper()
	status, body, _ := h.request(t, http.MethodGet, "/readyz", nil)
	return status, body
}

func (h *harness) healthz(t *testing.T) (int, []byte) {
	t.Helper()
	status, body, _ := h.request(t, http.MethodGet, "/healthz", nil)
	return status, body
}

func eventually(t *testing.T, timeout, interval time.Duration, description string, fn func() error) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		err := fn()
		if err == nil {
			return
		}
		lastErr = err
		if time.Now().After(deadline) {
			t.Fatalf("%s: timeout after %s: last error: %v", description, timeout, lastErr)
		}
		time.Sleep(interval)
	}
}

func stopContainer(t *testing.T, container testcontainers.Container) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	timeout := 10 * time.Second
	if err := container.Stop(ctx, &timeout); err != nil {
		t.Fatalf("stop container: %v", err)
	}
	t.Cleanup(func() {
		if !container.IsRunning() {
			startContainer(t, container)
		}
	})
}

func startContainer(t *testing.T, container testcontainers.Container) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := container.Start(ctx); err != nil {
		t.Fatalf("start container: %v", err)
	}
}

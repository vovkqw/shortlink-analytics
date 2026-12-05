package redirect

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"
	"github.com/vovkqw/shortlink-analytics/internal/link"
	"github.com/vovkqw/shortlink-analytics/internal/observability"
	"github.com/vovkqw/shortlink-analytics/internal/storage/redisx"
)

type fakeRepo struct {
	mu      sync.Mutex
	calls   int
	result  link.Link
	err     error
	delay   time.Duration
	getFn   func(call int) (link.Link, error)
	started chan struct{}
	once    sync.Once
}

func (r *fakeRepo) GetByCode(context.Context, string) (link.Link, error) {
	r.mu.Lock()
	r.calls++
	call := r.calls
	result := r.result
	err := r.err
	delay := r.delay
	getFn := r.getFn
	started := r.started
	r.mu.Unlock()

	if started != nil {
		r.once.Do(func() { close(started) })
	}
	if delay > 0 {
		time.Sleep(delay)
	}
	if getFn != nil {
		return getFn(call)
	}
	return result, err
}

func (r *fakeRepo) callCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

type fakeCache struct {
	mu        sync.Mutex
	getResult link.Link
	getHit    bool
	getErr    error
	getFn     func(call int) (link.Link, bool, error)
	setErr    error
	delErr    error

	getCalls int
	setCalls int
	delCalls int
}

func (c *fakeCache) Get(context.Context, string) (link.Link, bool, error) {
	c.mu.Lock()
	c.getCalls++
	call := c.getCalls
	result := c.getResult
	hit := c.getHit
	err := c.getErr
	getFn := c.getFn
	c.mu.Unlock()

	if getFn != nil {
		return getFn(call)
	}
	return result, hit, err
}

func (c *fakeCache) Set(context.Context, string, link.Link, time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.setCalls++
	return c.setErr
}

func (c *fakeCache) Del(context.Context, string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.delCalls++
	return c.delErr
}

func newTestMetrics() *observability.CacheMetrics {
	return observability.NewCacheMetrics(prometheus.NewRegistry())
}

func assertRedirectResults(t *testing.T, metrics *observability.CacheMetrics, want map[string]float64) {
	t.Helper()

	var total float64
	for _, result := range []string{"hit_cache", "hit_db", "not_found", "expired", "error"} {
		got := testutil.ToFloat64(metrics.Redirects.WithLabelValues(result))
		total += got
		if got != want[result] {
			t.Fatalf("redirects_total{result=%q} = %v, want %v", result, got, want[result])
		}
	}

	var wantTotal float64
	for _, count := range want {
		wantTotal += count
	}
	if total != wantTotal {
		t.Fatalf("redirects_total sum = %v, want %v (all results must be counted exactly once)", total, wantTotal)
	}
}

func newRedisCache(t *testing.T) (*redisx.Cache, *redis.Client) {
	t.Helper()

	mr := miniredis.RunT(t)
	client, err := redisx.New(mr.Addr(), "")
	if err != nil {
		t.Fatalf("redisx.New() error = %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})

	return redisx.NewCache(client), client
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestResolveCacheHit(t *testing.T) {
	cache, _ := newRedisCache(t)
	ctx := context.Background()
	expiresAt := time.Now().UTC().Add(time.Hour)
	cached := link.Link{
		Code:      "hit123",
		TargetURL: "https://example.com/hit",
		ExpiresAt: &expiresAt,
	}
	if err := cache.Set(ctx, "hit123", cached, time.Hour); err != nil {
		t.Fatalf("cache.Set() error = %v", err)
	}

	repo := &fakeRepo{err: errors.New("repository must not be called")}
	svc := NewService(repo, cache, time.Hour, discardLogger(), newTestMetrics())

	got, err := svc.Resolve(ctx, "hit123")
	if err != nil {
		t.Fatalf("Resolve() error = %v", err)
	}
	if got.Code != "hit123" || got.TargetURL != cached.TargetURL {
		t.Fatalf("Resolve() = %#v, want cached link", got)
	}
	if repo.calls != 0 {
		t.Fatalf("repository calls = %d, want 0", repo.calls)
	}
}

func TestResolveCacheMissThenHit(t *testing.T) {
	cache, _ := newRedisCache(t)
	ctx := context.Background()
	expiresAt := time.Now().UTC().Add(time.Hour)
	repo := &fakeRepo{result: link.Link{
		Code:      "miss123",
		TargetURL: "https://example.com/miss",
		ExpiresAt: &expiresAt,
	}}
	svc := NewService(repo, cache, time.Hour, discardLogger(), newTestMetrics())

	first, err := svc.Resolve(ctx, "miss123")
	if err != nil {
		t.Fatalf("first Resolve() error = %v", err)
	}
	if first.TargetURL != repo.result.TargetURL {
		t.Fatalf("first Resolve().TargetURL = %q", first.TargetURL)
	}
	if repo.calls != 1 {
		t.Fatalf("repository calls after first Resolve = %d, want 1", repo.calls)
	}

	second, err := svc.Resolve(ctx, "miss123")
	if err != nil {
		t.Fatalf("second Resolve() error = %v", err)
	}
	if second.TargetURL != repo.result.TargetURL {
		t.Fatalf("second Resolve().TargetURL = %q", second.TargetURL)
	}
	if repo.calls != 1 {
		t.Fatalf("repository calls after second Resolve = %d, want 1", repo.calls)
	}
}

func TestResolveExpiredFromCache(t *testing.T) {
	cache, _ := newRedisCache(t)
	ctx := context.Background()
	expiredAt := time.Now().UTC().Add(-time.Minute)
	cached := link.Link{
		Code:      "expired1",
		TargetURL: "https://example.com/expired",
		ExpiresAt: &expiredAt,
	}
	if err := cache.Set(ctx, "expired1", cached, time.Hour); err != nil {
		t.Fatalf("cache.Set() error = %v", err)
	}

	repo := &fakeRepo{err: errors.New("repository must not be called")}
	metrics := newTestMetrics()
	svc := NewService(repo, cache, time.Hour, discardLogger(), metrics)

	_, err := svc.Resolve(ctx, "expired1")
	if !errors.Is(err, link.ErrExpired) {
		t.Fatalf("Resolve() error = %v, want ErrExpired", err)
	}
	if repo.calls != 0 {
		t.Fatalf("repository calls = %d, want 0", repo.calls)
	}
	if got := testutil.ToFloat64(metrics.Hits); got != 1 {
		t.Fatalf("cache_hits_total = %v, want 1", got)
	}
	if got := testutil.ToFloat64(metrics.Misses); got != 0 {
		t.Fatalf("cache_misses_total = %v, want 0", got)
	}

	_, hit, err := cache.Get(ctx, "expired1")
	if err != nil {
		t.Fatalf("cache.Get() error = %v", err)
	}
	if hit {
		t.Fatal("expired key was not deleted from cache")
	}
}

func TestResolveDisabledFromCache(t *testing.T) {
	cache, _ := newRedisCache(t)
	ctx := context.Background()
	cached := link.Link{
		Code:      "disabled1",
		TargetURL: "https://example.com/disabled",
		Disabled:  true,
	}
	if err := cache.Set(ctx, "disabled1", cached, time.Hour); err != nil {
		t.Fatalf("cache.Set() error = %v", err)
	}

	repo := &fakeRepo{err: errors.New("repository must not be called")}
	svc := NewService(repo, cache, time.Hour, discardLogger(), newTestMetrics())

	_, err := svc.Resolve(ctx, "disabled1")
	if !errors.Is(err, link.ErrDisabled) {
		t.Fatalf("Resolve() error = %v, want ErrDisabled", err)
	}
	if repo.calls != 0 {
		t.Fatalf("repository calls = %d, want 0", repo.calls)
	}

	_, hit, err := cache.Get(ctx, "disabled1")
	if err != nil {
		t.Fatalf("cache.Get() error = %v", err)
	}
	if hit {
		t.Fatal("disabled key was not deleted from cache")
	}
}

func TestResolveRepositoryInvalidNotCached(t *testing.T) {
	past := time.Now().UTC().Add(-time.Minute)
	tests := []struct {
		name    string
		result  link.Link
		wantErr error
	}{
		{
			name:    "expired",
			result:  link.Link{Code: "repoexp", TargetURL: "https://example.com/expired", ExpiresAt: &past},
			wantErr: link.ErrExpired,
		},
		{
			name:    "disabled",
			result:  link.Link{Code: "repodis", TargetURL: "https://example.com/disabled", Disabled: true},
			wantErr: link.ErrDisabled,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cache, _ := newRedisCache(t)
			ctx := context.Background()
			repo := &fakeRepo{result: tt.result}
			svc := NewService(repo, cache, time.Hour, discardLogger(), newTestMetrics())

			_, err := svc.Resolve(ctx, tt.result.Code)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Resolve() error = %v, want %v", err, tt.wantErr)
			}
			if repo.calls != 1 {
				t.Fatalf("repository calls = %d, want 1", repo.calls)
			}

			_, hit, err := cache.Get(ctx, tt.result.Code)
			if err != nil {
				t.Fatalf("cache.Get() error = %v", err)
			}
			if hit {
				t.Fatal("invalid link was cached")
			}
		})
	}
}

func TestResolveRepositoryNotFound(t *testing.T) {
	cache, _ := newRedisCache(t)
	ctx := context.Background()
	repo := &fakeRepo{err: link.ErrNotFound}
	svc := NewService(repo, cache, time.Hour, discardLogger(), newTestMetrics())

	_, err := svc.Resolve(ctx, "missing")
	if !errors.Is(err, link.ErrNotFound) {
		t.Fatalf("Resolve() error = %v, want ErrNotFound", err)
	}
	if repo.calls != 1 {
		t.Fatalf("repository calls = %d, want 1", repo.calls)
	}

	_, hit, err := cache.Get(ctx, "missing")
	if err != nil {
		t.Fatalf("cache.Get() error = %v", err)
	}
	if hit {
		t.Fatal("missing link was cached")
	}
}

func TestResolveTTL(t *testing.T) {
	now := time.Now().UTC()
	tests := []struct {
		name    string
		expires *time.Time
		maxTTL  time.Duration
	}{
		{
			name:    "expires sooner than cache TTL",
			expires: timePtr(now.Add(10 * time.Minute)),
			maxTTL:  10 * time.Minute,
		},
		{
			name:    "nil expires uses cache TTL",
			expires: nil,
			maxTTL:  time.Hour,
		},
		{
			name:    "cache TTL caps longer expiry",
			expires: timePtr(now.Add(2 * time.Hour)),
			maxTTL:  time.Hour,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cache, client := newRedisCache(t)
			ctx := context.Background()
			repo := &fakeRepo{result: link.Link{
				Code:      "ttl123",
				TargetURL: "https://example.com/ttl",
				ExpiresAt: tt.expires,
			}}
			svc := NewService(repo, cache, time.Hour, discardLogger(), newTestMetrics())

			if _, err := svc.Resolve(ctx, "ttl123"); err != nil {
				t.Fatalf("Resolve() error = %v", err)
			}

			ttl, err := client.TTL(ctx, "link:ttl123").Result()
			if err != nil {
				t.Fatalf("TTL() error = %v", err)
			}
			if ttl <= 0 || ttl > tt.maxTTL {
				t.Fatalf("TTL = %v, want 0 < TTL <= %v", ttl, tt.maxTTL)
			}
		})
	}
}

func TestResolveRedisUnavailableFailsOpen(t *testing.T) {
	ctx := context.Background()
	expiresAt := time.Now().UTC().Add(time.Hour)
	repo := &fakeRepo{result: link.Link{
		Code:      "db123",
		TargetURL: "https://example.com/db",
		ExpiresAt: &expiresAt,
	}}
	cache := &fakeCache{getErr: errors.New("redis is down")}
	svc := NewService(repo, cache, time.Hour, discardLogger(), newTestMetrics())

	got, err := svc.Resolve(ctx, "db123")
	if err != nil {
		t.Fatalf("Resolve() error = %v, want nil (fail-open)", err)
	}
	if got.TargetURL != repo.result.TargetURL {
		t.Fatalf("Resolve().TargetURL = %q", got.TargetURL)
	}
	if repo.calls != 1 {
		t.Fatalf("repository calls = %d, want 1", repo.calls)
	}
	if cache.getCalls != 1 {
		t.Fatalf("cache.Get calls = %d, want 1", cache.getCalls)
	}
}

func TestResolveCacheSetErrorStillReturnsLink(t *testing.T) {
	ctx := context.Background()
	expiresAt := time.Now().UTC().Add(time.Hour)
	repo := &fakeRepo{result: link.Link{
		Code:      "set123",
		TargetURL: "https://example.com/set",
		ExpiresAt: &expiresAt,
	}}
	cache := &fakeCache{setErr: errors.New("set failed")}
	svc := NewService(repo, cache, time.Hour, discardLogger(), newTestMetrics())

	got, err := svc.Resolve(ctx, "set123")
	if err != nil {
		t.Fatalf("Resolve() error = %v, want nil", err)
	}
	if got.TargetURL != repo.result.TargetURL {
		t.Fatalf("Resolve().TargetURL = %q", got.TargetURL)
	}
	if cache.setCalls != 1 {
		t.Fatalf("cache.Set calls = %d, want 1", cache.setCalls)
	}
}

func TestResolveCacheDeleteErrorStillReturnsDomainError(t *testing.T) {
	ctx := context.Background()
	expiredAt := time.Now().UTC().Add(-time.Minute)
	cache := &fakeCache{
		getResult: link.Link{
			Code:      "delerr",
			TargetURL: "https://example.com/dele",
			ExpiresAt: &expiredAt,
		},
		getHit: true,
		delErr: errors.New("delete failed"),
	}
	repo := &fakeRepo{err: errors.New("repository must not be called")}
	svc := NewService(repo, cache, time.Hour, discardLogger(), newTestMetrics())

	_, err := svc.Resolve(ctx, "delerr")
	if !errors.Is(err, link.ErrExpired) {
		t.Fatalf("Resolve() error = %v, want ErrExpired", err)
	}
	if cache.delCalls != 1 {
		t.Fatalf("cache.Del calls = %d, want 1", cache.delCalls)
	}
	if repo.calls != 0 {
		t.Fatalf("repository calls = %d, want 0", repo.calls)
	}
}

func TestResolveLogsSource(t *testing.T) {
	cache, _ := newRedisCache(t)
	ctx := context.Background()
	expiresAt := time.Now().UTC().Add(time.Hour)
	cached := link.Link{Code: "loghit", TargetURL: "https://example.com/log", ExpiresAt: &expiresAt}
	if err := cache.Set(ctx, "loghit", cached, time.Hour); err != nil {
		t.Fatalf("cache.Set() error = %v", err)
	}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	repo := &fakeRepo{result: link.Link{Code: "logdb", TargetURL: "https://example.com/db", ExpiresAt: &expiresAt}}
	svc := NewService(repo, cache, time.Hour, logger, newTestMetrics())

	if _, err := svc.Resolve(ctx, "loghit"); err != nil {
		t.Fatalf("cache hit Resolve() error = %v", err)
	}
	if _, err := svc.Resolve(ctx, "logdb"); err != nil {
		t.Fatalf("db Resolve() error = %v", err)
	}

	logged := logBuf.String()
	if !strings.Contains(logged, "source=hit_cache") {
		t.Fatalf("log does not contain hit_cache: %q", logged)
	}
	if !strings.Contains(logged, "source=hit_db") {
		t.Fatalf("log does not contain hit_db: %q", logged)
	}
}

func TestResolveSingleflightColdCode(t *testing.T) {
	const goroutines = 100

	cache := &fakeCache{}
	repo := &fakeRepo{
		delay:  50 * time.Millisecond,
		result: link.Link{Code: "cold123", TargetURL: "https://example.com/cold"},
	}
	metrics := newTestMetrics()
	svc := NewService(repo, cache, time.Hour, discardLogger(), metrics)

	var wg sync.WaitGroup
	errCh := make(chan error, goroutines)
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, err := svc.Resolve(context.Background(), "cold123")
			if err != nil {
				errCh <- err
				return
			}
			if got.TargetURL != repo.result.TargetURL {
				errCh <- errors.New("unexpected target URL")
			}
		}()
	}
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("Resolve() error = %v", err)
	}
	if got := repo.callCount(); got != 1 {
		t.Fatalf("repository calls = %d, want 1", got)
	}
	if cache.setCalls != 1 {
		t.Fatalf("cache.Set calls = %d, want 1", cache.setCalls)
	}
	if got := testutil.ToFloat64(metrics.Hits); got != 0 {
		t.Fatalf("cache_hits_total = %v, want 0", got)
	}
	if got := testutil.ToFloat64(metrics.Misses); got != goroutines {
		t.Fatalf("cache_misses_total = %v, want %d", got, goroutines)
	}
}

func TestResolveCanceledWaiter(t *testing.T) {
	started := make(chan struct{})
	repo := &fakeRepo{
		delay:   100 * time.Millisecond,
		result:  link.Link{Code: "cancel123", TargetURL: "https://example.com/cancel"},
		started: started,
	}
	metrics := newTestMetrics()
	svc := NewService(repo, &fakeCache{}, time.Hour, discardLogger(), metrics)

	ctx, cancel := context.WithCancel(context.Background())
	start := make(chan struct{})
	var wg sync.WaitGroup
	var canceledErr error
	var other link.Link
	var otherErr error

	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		_, canceledErr = svc.Resolve(ctx, "cancel123")
	}()
	go func() {
		defer wg.Done()
		<-start
		other, otherErr = svc.Resolve(context.Background(), "cancel123")
	}()
	close(start)

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("repository was not called")
	}
	cancel()
	wg.Wait()

	if !errors.Is(canceledErr, context.Canceled) {
		t.Fatalf("canceled Resolve() error = %v, want context.Canceled", canceledErr)
	}
	if otherErr != nil {
		t.Fatalf("other Resolve() error = %v", otherErr)
	}
	if other.TargetURL != repo.result.TargetURL {
		t.Fatalf("other Resolve().TargetURL = %q, want %q", other.TargetURL, repo.result.TargetURL)
	}
	if got := repo.callCount(); got != 1 {
		t.Fatalf("repository calls = %d, want 1", got)
	}
	if got := testutil.ToFloat64(metrics.Hits); got != 0 {
		t.Fatalf("cache_hits_total = %v, want 0", got)
	}
	if got := testutil.ToFloat64(metrics.Misses); got != 1 {
		t.Fatalf("cache_misses_total = %v, want 1", got)
	}
	assertRedirectResults(t, metrics, map[string]float64{"hit_db": 1})
}

func TestResolveRepositoryErrorNotCached(t *testing.T) {
	cache := &fakeCache{}
	repo := &fakeRepo{
		getFn: func(call int) (link.Link, error) {
			if call == 1 {
				return link.Link{}, errors.New("database unavailable")
			}
			return link.Link{Code: "retry123", TargetURL: "https://example.com/retry"}, nil
		},
	}
	metrics := newTestMetrics()
	svc := NewService(repo, cache, time.Hour, discardLogger(), metrics)

	if _, err := svc.Resolve(context.Background(), "retry123"); err == nil {
		t.Fatal("first Resolve() error = nil, want repository error")
	}
	if cache.setCalls != 0 {
		t.Fatalf("cache.Set calls after error = %d, want 0", cache.setCalls)
	}
	if got := repo.callCount(); got != 1 {
		t.Fatalf("repository calls after error = %d, want 1", got)
	}
	if got := testutil.ToFloat64(metrics.Hits); got != 0 {
		t.Fatalf("cache_hits_total after error = %v, want 0", got)
	}
	if got := testutil.ToFloat64(metrics.Misses); got != 1 {
		t.Fatalf("cache_misses_total after error = %v, want 1", got)
	}

	got, err := svc.Resolve(context.Background(), "retry123")
	if err != nil {
		t.Fatalf("second Resolve() error = %v", err)
	}
	if got.TargetURL != "https://example.com/retry" {
		t.Fatalf("second Resolve().TargetURL = %q", got.TargetURL)
	}
	if cache.setCalls != 1 {
		t.Fatalf("cache.Set calls after success = %d, want 1", cache.setCalls)
	}
	if calls := repo.callCount(); calls != 2 {
		t.Fatalf("repository calls after success = %d, want 2", calls)
	}
	if got := testutil.ToFloat64(metrics.Misses); got != 2 {
		t.Fatalf("cache_misses_total after success = %v, want 2", got)
	}
}

func TestResolveMissMetricsOnRepositoryErrors(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "not found", err: link.ErrNotFound},
		{name: "expired", err: link.ErrExpired},
		{name: "disabled", err: link.ErrDisabled},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			metrics := newTestMetrics()
			cache := &fakeCache{}
			repo := &fakeRepo{err: tt.err}
			svc := NewService(repo, cache, time.Hour, discardLogger(), metrics)

			_, err := svc.Resolve(context.Background(), "missing")
			if !errors.Is(err, tt.err) {
				t.Fatalf("Resolve() error = %v, want %v", err, tt.err)
			}
			if got := testutil.ToFloat64(metrics.Misses); got != 1 {
				t.Fatalf("cache_misses_total = %v, want 1", got)
			}
			if got := testutil.ToFloat64(metrics.Hits); got != 0 {
				t.Fatalf("cache_hits_total = %v, want 0", got)
			}
		})
	}
}

func TestResolveDoubleCheckHit(t *testing.T) {
	cached := link.Link{Code: "double123", TargetURL: "https://example.com/double"}
	cache := &fakeCache{
		getFn: func(call int) (link.Link, bool, error) {
			if call == 1 {
				return link.Link{}, false, nil
			}
			return cached, true, nil
		},
	}
	repo := &fakeRepo{err: errors.New("repository must not be called")}
	metrics := newTestMetrics()
	svc := NewService(repo, cache, time.Hour, discardLogger(), metrics)

	got, err := svc.Resolve(context.Background(), "double123")
	if err != nil {
		t.Fatalf("Resolve() error = %v", err)
	}
	if got.TargetURL != cached.TargetURL {
		t.Fatalf("Resolve().TargetURL = %q, want %q", got.TargetURL, cached.TargetURL)
	}
	if repo.calls != 0 {
		t.Fatalf("repository calls = %d, want 0", repo.calls)
	}
	if cache.getCalls != 2 {
		t.Fatalf("cache.Get calls = %d, want 2", cache.getCalls)
	}
	if cache.setCalls != 0 {
		t.Fatalf("cache.Set calls = %d, want 0", cache.setCalls)
	}
	if got := testutil.ToFloat64(metrics.Hits); got != 1 {
		t.Fatalf("cache_hits_total = %v, want 1", got)
	}
	if got := testutil.ToFloat64(metrics.Misses); got != 0 {
		t.Fatalf("cache_misses_total = %v, want 0", got)
	}
}

func TestResolveCanceledCacheGet(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	metrics := newTestMetrics()
	cache := &fakeCache{getErr: context.Canceled}
	repo := &fakeRepo{err: errors.New("repository must not be called")}
	svc := NewService(repo, cache, time.Hour, logger, metrics)

	_, err := svc.Resolve(ctx, "canceledget")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Resolve() error = %v, want context.Canceled", err)
	}
	if cache.getCalls != 1 {
		t.Fatalf("cache.Get calls = %d, want 1", cache.getCalls)
	}
	if got := repo.callCount(); got != 0 {
		t.Fatalf("repository calls = %d, want 0", got)
	}
	if got := testutil.ToFloat64(metrics.Errors.WithLabelValues("get")); got != 0 {
		t.Fatalf("cache_errors_total{op=get} = %v, want 0", got)
	}
	if got := testutil.ToFloat64(metrics.Hits); got != 0 {
		t.Fatalf("cache_hits_total = %v, want 0", got)
	}
	if got := testutil.ToFloat64(metrics.Misses); got != 0 {
		t.Fatalf("cache_misses_total = %v, want 0", got)
	}
	if strings.Contains(logBuf.String(), "cache get failed") {
		t.Fatalf("log contains cache get failed: %q", logBuf.String())
	}
}

func TestResolveMetrics(t *testing.T) {
	t.Run("cache hit", func(t *testing.T) {
		metrics := newTestMetrics()
		cache := &fakeCache{
			getResult: link.Link{Code: "metricshit", TargetURL: "https://example.com/hit"},
			getHit:    true,
		}
		svc := NewService(&fakeRepo{err: errors.New("repository must not be called")}, cache, time.Hour, discardLogger(), metrics)

		if _, err := svc.Resolve(context.Background(), "metricshit"); err != nil {
			t.Fatalf("Resolve() error = %v", err)
		}
		if got := testutil.ToFloat64(metrics.Hits); got != 1 {
			t.Fatalf("cache_hits_total = %v, want 1", got)
		}
		if got := testutil.ToFloat64(metrics.Misses); got != 0 {
			t.Fatalf("cache_misses_total = %v, want 0", got)
		}
	})

	t.Run("cache miss", func(t *testing.T) {
		metrics := newTestMetrics()
		cache := &fakeCache{}
		repo := &fakeRepo{result: link.Link{Code: "metricsmiss", TargetURL: "https://example.com/miss"}}
		svc := NewService(repo, cache, time.Hour, discardLogger(), metrics)

		if _, err := svc.Resolve(context.Background(), "metricsmiss"); err != nil {
			t.Fatalf("Resolve() error = %v", err)
		}
		if got := testutil.ToFloat64(metrics.Misses); got != 1 {
			t.Fatalf("cache_misses_total = %v, want 1", got)
		}
		if got := testutil.ToFloat64(metrics.Hits); got != 0 {
			t.Fatalf("cache_hits_total = %v, want 0", got)
		}
	})

	t.Run("cache get error", func(t *testing.T) {
		metrics := newTestMetrics()
		cache := &fakeCache{getErr: errors.New("redis unavailable")}
		repo := &fakeRepo{result: link.Link{Code: "metricserr", TargetURL: "https://example.com/error"}}
		svc := NewService(repo, cache, time.Hour, discardLogger(), metrics)

		if _, err := svc.Resolve(context.Background(), "metricserr"); err != nil {
			t.Fatalf("Resolve() error = %v", err)
		}
		if got := testutil.ToFloat64(metrics.Errors.WithLabelValues("get")); got != 1 {
			t.Fatalf("cache_errors_total{op=get} = %v, want 1", got)
		}
		if got := testutil.ToFloat64(metrics.Misses); got != 1 {
			t.Fatalf("cache_misses_total = %v, want 1", got)
		}
		if got := testutil.ToFloat64(metrics.Hits); got != 0 {
			t.Fatalf("cache_hits_total = %v, want 0", got)
		}
	})
}

func TestResolveRedirectMetrics(t *testing.T) {
	t.Run("cache hit", func(t *testing.T) {
		metrics := newTestMetrics()
		cache := &fakeCache{
			getResult: link.Link{Code: "hit", TargetURL: "https://example.com/hit"},
			getHit:    true,
		}
		svc := NewService(&fakeRepo{err: errors.New("repository must not be called")}, cache, time.Hour, discardLogger(), metrics)

		if _, err := svc.Resolve(context.Background(), "hit"); err != nil {
			t.Fatalf("Resolve() error = %v", err)
		}
		assertRedirectResults(t, metrics, map[string]float64{"hit_cache": 1})
	})

	t.Run("db hit", func(t *testing.T) {
		metrics := newTestMetrics()
		cache := &fakeCache{}
		repo := &fakeRepo{result: link.Link{Code: "db", TargetURL: "https://example.com/db"}}
		svc := NewService(repo, cache, time.Hour, discardLogger(), metrics)

		if _, err := svc.Resolve(context.Background(), "db"); err != nil {
			t.Fatalf("Resolve() error = %v", err)
		}
		assertRedirectResults(t, metrics, map[string]float64{"hit_db": 1})
	})

	t.Run("db hit after cache error", func(t *testing.T) {
		metrics := newTestMetrics()
		cache := &fakeCache{getErr: errors.New("redis unavailable")}
		repo := &fakeRepo{result: link.Link{Code: "failopen", TargetURL: "https://example.com/failopen"}}
		svc := NewService(repo, cache, time.Hour, discardLogger(), metrics)

		if _, err := svc.Resolve(context.Background(), "failopen"); err != nil {
			t.Fatalf("Resolve() error = %v", err)
		}
		assertRedirectResults(t, metrics, map[string]float64{"hit_db": 1})
	})

	t.Run("not found", func(t *testing.T) {
		metrics := newTestMetrics()
		svc := NewService(&fakeRepo{err: link.ErrNotFound}, &fakeCache{}, time.Hour, discardLogger(), metrics)

		_, err := svc.Resolve(context.Background(), "missing")
		if !errors.Is(err, link.ErrNotFound) {
			t.Fatalf("Resolve() error = %v, want ErrNotFound", err)
		}
		assertRedirectResults(t, metrics, map[string]float64{"not_found": 1})
	})

	t.Run("expired cache hit", func(t *testing.T) {
		metrics := newTestMetrics()
		expiredAt := time.Now().UTC().Add(-time.Minute)
		cache := &fakeCache{
			getResult: link.Link{Code: "expired", TargetURL: "https://example.com/expired", ExpiresAt: &expiredAt},
			getHit:    true,
		}
		svc := NewService(&fakeRepo{err: errors.New("repository must not be called")}, cache, time.Hour, discardLogger(), metrics)

		_, err := svc.Resolve(context.Background(), "expired")
		if !errors.Is(err, link.ErrExpired) {
			t.Fatalf("Resolve() error = %v, want ErrExpired", err)
		}
		assertRedirectResults(t, metrics, map[string]float64{"expired": 1})
	})

	t.Run("repository expired", func(t *testing.T) {
		metrics := newTestMetrics()
		expiredAt := time.Now().UTC().Add(-time.Minute)
		repo := &fakeRepo{result: link.Link{Code: "repoexpired", TargetURL: "https://example.com/expired", ExpiresAt: &expiredAt}}
		svc := NewService(repo, &fakeCache{}, time.Hour, discardLogger(), metrics)

		_, err := svc.Resolve(context.Background(), "repoexpired")
		if !errors.Is(err, link.ErrExpired) {
			t.Fatalf("Resolve() error = %v, want ErrExpired", err)
		}
		assertRedirectResults(t, metrics, map[string]float64{"expired": 1})
	})

	t.Run("repository disabled", func(t *testing.T) {
		metrics := newTestMetrics()
		repo := &fakeRepo{result: link.Link{Code: "repodisabled", TargetURL: "https://example.com/disabled", Disabled: true}}
		svc := NewService(repo, &fakeCache{}, time.Hour, discardLogger(), metrics)

		_, err := svc.Resolve(context.Background(), "repodisabled")
		if !errors.Is(err, link.ErrDisabled) {
			t.Fatalf("Resolve() error = %v, want ErrDisabled", err)
		}
		assertRedirectResults(t, metrics, map[string]float64{"expired": 1})
	})

	t.Run("disabled cache hit", func(t *testing.T) {
		metrics := newTestMetrics()
		cache := &fakeCache{
			getResult: link.Link{Code: "disabled", TargetURL: "https://example.com/disabled", Disabled: true},
			getHit:    true,
		}
		svc := NewService(&fakeRepo{err: errors.New("repository must not be called")}, cache, time.Hour, discardLogger(), metrics)

		_, err := svc.Resolve(context.Background(), "disabled")
		if !errors.Is(err, link.ErrDisabled) {
			t.Fatalf("Resolve() error = %v, want ErrDisabled", err)
		}
		assertRedirectResults(t, metrics, map[string]float64{"expired": 1})
	})

	t.Run("error", func(t *testing.T) {
		metrics := newTestMetrics()
		repo := &fakeRepo{err: link.ErrUnavailable}
		svc := NewService(repo, &fakeCache{}, time.Hour, discardLogger(), metrics)

		_, err := svc.Resolve(context.Background(), "unavailable")
		if !errors.Is(err, link.ErrUnavailable) {
			t.Fatalf("Resolve() error = %v, want ErrUnavailable", err)
		}
		assertRedirectResults(t, metrics, map[string]float64{"error": 1})
	})

	t.Run("client cancellation is not an error result", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		metrics := newTestMetrics()
		cache := &fakeCache{getErr: context.Canceled}
		svc := NewService(&fakeRepo{err: errors.New("repository must not be called")}, cache, time.Hour, discardLogger(), metrics)

		_, err := svc.Resolve(ctx, "canceled")
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Resolve() error = %v, want context.Canceled", err)
		}
		assertRedirectResults(t, metrics, nil)
	})
}

func TestResolvePanicRecovered(t *testing.T) {
	repo := &fakeRepo{
		getFn: func(int) (link.Link, error) {
			panic("boom")
		},
	}
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	metrics := newTestMetrics()
	svc := NewService(repo, &fakeCache{}, time.Hour, logger, metrics)

	if _, err := svc.Resolve(context.Background(), "panic123"); err == nil {
		t.Fatal("Resolve() error = nil, want recovered panic error")
	}
	if got := repo.callCount(); got != 1 {
		t.Fatalf("repository calls = %d, want 1", got)
	}
	if got := testutil.ToFloat64(metrics.Misses); got != 1 {
		t.Fatalf("cache_misses_total = %v, want 1", got)
	}
	if got := testutil.ToFloat64(metrics.Hits); got != 0 {
		t.Fatalf("cache_hits_total = %v, want 0", got)
	}
	logged := logBuf.String()
	if !strings.Contains(logged, "redirect load panic") {
		t.Fatalf("log does not contain panic message: %q", logged)
	}
	if !strings.Contains(logged, "stack") {
		t.Fatalf("log does not contain stack: %q", logged)
	}
}

func timePtr(t time.Time) *time.Time {
	return &t
}

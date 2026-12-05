package redisx

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/vovkqw/shortlink-analytics/internal/link"
)

func newTestCache(t *testing.T) (*Cache, *redis.Client) {
	t.Helper()

	mr := miniredis.RunT(t)
	client, err := New(mr.Addr(), "")
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})

	return NewCache(client), client
}

func TestNewRejectsEmptyAddr(t *testing.T) {
	if _, err := New("", ""); err == nil {
		t.Fatal("New(\"\", \"\") error = nil, want error")
	}
}

func TestNewOptions(t *testing.T) {
	client, err := New("localhost:6379", "")
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})

	options := client.Options()
	if options.DialTimeout != time.Second {
		t.Fatalf("DialTimeout = %v, want 1s", options.DialTimeout)
	}
	if options.ReadTimeout != 500*time.Millisecond {
		t.Fatalf("ReadTimeout = %v, want 500ms", options.ReadTimeout)
	}
	if options.WriteTimeout != 500*time.Millisecond {
		t.Fatalf("WriteTimeout = %v, want 500ms", options.WriteTimeout)
	}
	// go-redis normalizes -1 to 0, which disables command retries.
	if options.MaxRetries != 0 {
		t.Fatalf("MaxRetries = %d, want 0 (retries disabled)", options.MaxRetries)
	}
	if options.PoolSize != 20 {
		t.Fatalf("PoolSize = %d, want 20", options.PoolSize)
	}
	if options.ClientName != "shortlink-analytics" {
		t.Fatalf("ClientName = %q, want shortlink-analytics", options.ClientName)
	}
}

func TestCacheSetGet(t *testing.T) {
	cache, _ := newTestCache(t)
	ctx := context.Background()
	expiresAt := time.Now().UTC().Add(time.Hour).Truncate(time.Second)
	createdAt := time.Now().UTC()
	want := link.Link{
		ID:        99,
		Code:      "other",
		TargetURL: "https://example.com/path",
		CreatedAt: createdAt,
		ExpiresAt: &expiresAt,
		Disabled:  true,
	}

	if err := cache.Set(ctx, "abc123", want, time.Hour); err != nil {
		t.Fatalf("Set() error = %v", err)
	}

	got, hit, err := cache.Get(ctx, "abc123")
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if !hit {
		t.Fatal("Get() hit = false, want true")
	}
	if got.Code != "abc123" {
		t.Fatalf("Get().Code = %q, want abc123", got.Code)
	}
	if got.TargetURL != want.TargetURL {
		t.Fatalf("Get().TargetURL = %q, want %q", got.TargetURL, want.TargetURL)
	}
	if got.ExpiresAt == nil || !got.ExpiresAt.Equal(expiresAt) {
		t.Fatalf("Get().ExpiresAt = %v, want %v", got.ExpiresAt, expiresAt)
	}
	if !got.Disabled {
		t.Fatal("Get().Disabled = false, want true")
	}
	if got.ID != 0 {
		t.Fatalf("Get().ID = %d, want 0 (ID must not be cached)", got.ID)
	}
	if !got.CreatedAt.IsZero() {
		t.Fatalf("Get().CreatedAt = %v, want zero (CreatedAt must not be cached)", got.CreatedAt)
	}
}

func TestCacheMiss(t *testing.T) {
	cache, _ := newTestCache(t)

	got, hit, err := cache.Get(context.Background(), "missing")
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if hit {
		t.Fatal("Get() hit = true, want false")
	}
	if got != (link.Link{}) {
		t.Fatalf("Get() link = %#v, want zero value", got)
	}
}

func TestCacheTTL(t *testing.T) {
	cache, client := newTestCache(t)
	ctx := context.Background()

	if err := cache.Set(ctx, "ttl123", link.Link{TargetURL: "https://example.com"}, 30*time.Minute); err != nil {
		t.Fatalf("Set() error = %v", err)
	}

	ttl, err := client.TTL(ctx, "link:ttl123").Result()
	if err != nil {
		t.Fatalf("TTL() error = %v", err)
	}
	if ttl <= 0 || ttl > 30*time.Minute {
		t.Fatalf("TTL = %v, want 0 < TTL <= 30m", ttl)
	}
}

func TestCacheJSONFields(t *testing.T) {
	cache, client := newTestCache(t)
	ctx := context.Background()

	if err := cache.Set(ctx, "json123", link.Link{
		TargetURL: "https://example.com",
		Disabled:  false,
	}, time.Hour); err != nil {
		t.Fatalf("Set() error = %v", err)
	}

	raw, err := client.Get(ctx, "link:json123").Result()
	if err != nil {
		t.Fatalf("raw Get() error = %v", err)
	}

	var fields map[string]any
	if err := json.Unmarshal([]byte(raw), &fields); err != nil {
		t.Fatalf("decode raw JSON: %v", err)
	}
	if len(fields) != 3 {
		t.Fatalf("cached JSON has %d fields, want 3: %s", len(fields), raw)
	}
	if fields["url"] != "https://example.com" {
		t.Fatalf("cached url = %v", fields["url"])
	}
	if fields["expires_at"] != nil {
		t.Fatalf("cached expires_at = %v, want null", fields["expires_at"])
	}
	if fields["disabled"] != false {
		t.Fatalf("cached disabled = %v, want false", fields["disabled"])
	}
	for _, extra := range []string{"id", "code", "created_at"} {
		if _, ok := fields[extra]; ok {
			t.Fatalf("cached JSON contains %q: %s", extra, raw)
		}
	}
}

func TestCacheDel(t *testing.T) {
	cache, client := newTestCache(t)
	ctx := context.Background()

	if err := cache.Set(ctx, "del123", link.Link{TargetURL: "https://example.com"}, time.Hour); err != nil {
		t.Fatalf("Set() error = %v", err)
	}
	if err := cache.Del(ctx, "del123"); err != nil {
		t.Fatalf("Del() error = %v", err)
	}

	_, hit, err := cache.Get(ctx, "del123")
	if err != nil {
		t.Fatalf("Get() after Del error = %v", err)
	}
	if hit {
		t.Fatal("Get() after Del hit = true, want false")
	}

	exists, err := client.Exists(ctx, "link:del123").Result()
	if err != nil {
		t.Fatalf("Exists() error = %v", err)
	}
	if exists != 0 {
		t.Fatalf("key exists after Del: %d", exists)
	}
}

func TestCacheInvalidJSON(t *testing.T) {
	cache, client := newTestCache(t)
	ctx := context.Background()

	if err := client.Set(ctx, "link:broken", "not-json", 0).Err(); err != nil {
		t.Fatalf("raw Set() error = %v", err)
	}

	_, hit, err := cache.Get(ctx, "broken")
	if err == nil {
		t.Fatal("Get() error = nil, want JSON error")
	}
	if hit {
		t.Fatal("Get() hit = true, want false")
	}
}

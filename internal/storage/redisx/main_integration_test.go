//go:build integration

package redisx

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/vovkqw/shortlink-analytics/internal/link"
)

var testRedisAddr string

func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)

	container, err := tcredis.Run(ctx, "redis:7-alpine",
		testcontainers.WithWaitStrategy(
			wait.ForLog("Ready to accept connections").WithStartupTimeout(30*time.Second),
		),
	)
	if err != nil {
		cancel()
		fmt.Fprintf(os.Stderr, "redis integration container: %v\n", err)
		os.Exit(1)
	}

	testRedisAddr, err = container.Endpoint(ctx, "")
	cancel()
	if err != nil {
		termCtx, termCancel := context.WithTimeout(context.Background(), 30*time.Second)
		_ = container.Terminate(termCtx)
		termCancel()
		fmt.Fprintf(os.Stderr, "redis integration endpoint: %v\n", err)
		os.Exit(1)
	}

	code := m.Run()

	termCtx, termCancel := context.WithTimeout(context.Background(), 30*time.Second)
	if err := container.Terminate(termCtx); err != nil {
		fmt.Fprintf(os.Stderr, "redis integration terminate: %v\n", err)
		if code == 0 {
			code = 1
		}
	}
	termCancel()
	os.Exit(code)
}

func newIntegrationClient(t *testing.T) *goredis.Client {
	t.Helper()

	client, err := New(testRedisAddr, "")
	if err != nil {
		t.Fatalf("New(%q, \"\") error = %v", testRedisAddr, err)
	}

	// LIFO: flush before closing the client.
	t.Cleanup(func() {
		_ = client.Close()
	})
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := client.FlushDB(ctx).Err(); err != nil {
			t.Logf("cleanup FlushDB() error = %v", err)
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("FlushDB() error = %v", err)
	}
	return client
}

func TestCache_SetGetDel(t *testing.T) {
	client := newIntegrationClient(t)
	cache := NewCache(client)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	const code = "integration-cache"
	expiresAt := time.Now().UTC().Add(2 * time.Hour).Truncate(time.Second)
	want := link.Link{
		Code:      code,
		TargetURL: "https://example.com/integration",
		ExpiresAt: &expiresAt,
		Disabled:  true,
	}
	const ttl = 10 * time.Minute

	if err := cache.Set(ctx, code, want, ttl); err != nil {
		t.Fatalf("Set() error = %v", err)
	}

	got, hit, err := cache.Get(ctx, code)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if !hit {
		t.Fatal("Get() hit = false, want true")
	}
	if got.Code != code {
		t.Fatalf("Get().Code = %q, want %q", got.Code, code)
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

	pttl, err := client.PTTL(ctx, cacheKey(code)).Result()
	if err != nil {
		t.Fatalf("PTTL() error = %v", err)
	}
	if pttl <= 0 || pttl > ttl {
		t.Fatalf("PTTL = %v, want 0 < PTTL <= %v", pttl, ttl)
	}

	if err := cache.Del(ctx, code); err != nil {
		t.Fatalf("Del() error = %v", err)
	}
	_, hit, err = cache.Get(ctx, code)
	if err != nil {
		t.Fatalf("Get() after Del error = %v", err)
	}
	if hit {
		t.Fatal("Get() after Del hit = true, want false")
	}
}

func TestDedup_FirstSeen(t *testing.T) {
	client := newIntegrationClient(t)
	dedup := NewDedup(client, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	eventID := uuidMustParse(t, "6f1c2d3e-4a5b-4c6d-8e7f-901234567890")

	seen, err := dedup.Seen(ctx, eventID)
	if err != nil {
		t.Fatalf("Seen() before Mark error = %v", err)
	}
	if seen {
		t.Fatal("Seen() before Mark = true, want false")
	}

	if err := dedup.Mark(ctx, eventID); err != nil {
		t.Fatalf("Mark() error = %v", err)
	}

	seen, err = dedup.Seen(ctx, eventID)
	if err != nil {
		t.Fatalf("Seen() after Mark error = %v", err)
	}
	if !seen {
		t.Fatal("Seen() after Mark = false, want true")
	}

	ttl, err := client.TTL(ctx, dedupKey(eventID)).Result()
	if err != nil {
		t.Fatalf("TTL() error = %v", err)
	}
	if ttl <= 23*time.Hour || ttl > 24*time.Hour {
		t.Fatalf("dedup TTL = %v, want about 24h", ttl)
	}
}

func uuidMustParse(t *testing.T, value string) uuid.UUID {
	t.Helper()
	parsed, err := uuid.Parse(value)
	if err != nil {
		t.Fatalf("uuid.Parse(%q) error = %v", value, err)
	}
	return parsed
}

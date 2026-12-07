package redisx

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

func TestDedupSeenMark(t *testing.T) {
	_, client := newTestCache(t)
	ctx := context.Background()
	dedup := NewDedup(client, 0)
	eventID := uuid.New()

	seen, err := dedup.Seen(ctx, eventID)
	if err != nil {
		t.Fatalf("Seen() error = %v", err)
	}
	if seen {
		t.Fatal("Seen() = true before Mark")
	}

	if err := dedup.Mark(ctx, eventID); err != nil {
		t.Fatalf("Mark() error = %v", err)
	}

	seen, err = dedup.Seen(ctx, eventID)
	if err != nil {
		t.Fatalf("Seen() after Mark error = %v", err)
	}
	if !seen {
		t.Fatal("Seen() = false after Mark")
	}

	value, err := client.Get(ctx, "dedup:"+eventID.String()).Result()
	if err != nil {
		t.Fatalf("Get key error = %v", err)
	}
	if value != "1" {
		t.Fatalf("dedup value = %q, want 1", value)
	}

	ttl, err := client.TTL(ctx, "dedup:"+eventID.String()).Result()
	if err != nil {
		t.Fatalf("TTL() error = %v", err)
	}
	if ttl <= 23*time.Hour || ttl > 24*time.Hour {
		t.Fatalf("dedup TTL = %v, want about 24h", ttl)
	}

	if err := dedup.Mark(ctx, eventID); err != nil {
		t.Fatalf("second Mark() error = %v", err)
	}
}

func TestDedupCustomTTL(t *testing.T) {
	_, client := newTestCache(t)
	ctx := context.Background()
	dedup := NewDedup(client, 90*time.Minute)
	eventID := uuid.New()

	if err := dedup.Mark(ctx, eventID); err != nil {
		t.Fatalf("Mark() error = %v", err)
	}

	ttl, err := client.TTL(ctx, "dedup:"+eventID.String()).Result()
	if err != nil {
		t.Fatalf("TTL() error = %v", err)
	}
	if ttl <= 89*time.Minute || ttl > 90*time.Minute {
		t.Fatalf("dedup TTL = %v, want about 90m", ttl)
	}
}

func TestDedupRedisUnavailable(t *testing.T) {
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("miniredis.Run() error = %v", err)
	}
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() {
		_ = client.Close()
	})

	dedup := NewDedup(client, 0)
	eventID := uuid.New()
	mr.Close()

	if _, err := dedup.Seen(context.Background(), eventID); err == nil {
		t.Fatal("Seen() error = nil after Redis close")
	}
	if err := dedup.Mark(context.Background(), eventID); err == nil {
		t.Fatal("Mark() error = nil after Redis close")
	}
}

package redisx

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newTestIdem(t *testing.T) (*Idem, *redis.Client) {
	t.Helper()

	_, client := newTestCache(t)
	return NewIdem(client), client
}

func TestIdemBeginStoreAndReplay(t *testing.T) {
	idem, client := newTestIdem(t)
	ctx := context.Background()
	const (
		key      = "request-1"
		bodyHash = "sha256-body"
	)
	body := []byte(`{"code":"abc123"}`)

	acquired, storedHash, storedBody, err := idem.Begin(ctx, key)
	if err != nil {
		t.Fatalf("first Begin() error = %v", err)
	}
	if !acquired || storedHash != "" || storedBody != nil {
		t.Fatalf("first Begin() = %v/%q/%q, want acquired", acquired, storedHash, storedBody)
	}

	acquired, storedHash, storedBody, err = idem.Begin(ctx, key)
	if err != nil {
		t.Fatalf("second Begin() error = %v", err)
	}
	if acquired || storedHash != "" || storedBody != nil {
		t.Fatalf("second Begin() = %v/%q/%q, want in progress", acquired, storedHash, storedBody)
	}

	if err := idem.Store(ctx, key, bodyHash, body); err != nil {
		t.Fatalf("Store() error = %v", err)
	}

	acquired, storedHash, storedBody, err = idem.Begin(ctx, key)
	if err != nil {
		t.Fatalf("Begin() after Store error = %v", err)
	}
	if acquired {
		t.Fatal("Begin() after Store acquired = true, want replay")
	}
	if storedHash != bodyHash {
		t.Fatalf("stored hash = %q, want %q", storedHash, bodyHash)
	}
	if !bytes.Equal(storedBody, body) {
		t.Fatalf("stored body = %q, want %q", storedBody, body)
	}

	lockTTL, err := client.TTL(ctx, "idem:"+key+":lock").Result()
	if err != nil {
		t.Fatalf("lock TTL error = %v", err)
	}
	if lockTTL <= 0 || lockTTL > 30*time.Second {
		t.Fatalf("lock TTL = %v, want 0 < TTL <= 30s", lockTTL)
	}
	responseTTL, err := client.TTL(ctx, "idem:"+key+":resp").Result()
	if err != nil {
		t.Fatalf("response TTL error = %v", err)
	}
	if responseTTL <= 23*time.Hour || responseTTL > 24*time.Hour {
		t.Fatalf("response TTL = %v, want about 24h", responseTTL)
	}
}

func TestIdemReplayAfterDeleteLock(t *testing.T) {
	idem, _ := newTestIdem(t)
	ctx := context.Background()
	const key = "request-2"
	body := []byte(`{"code":"def456"}`)

	if acquired, _, _, err := idem.Begin(ctx, key); err != nil || !acquired {
		t.Fatalf("Begin() = %v/%v, want acquired", acquired, err)
	}
	if err := idem.Store(ctx, key, "hash", body); err != nil {
		t.Fatalf("Store() error = %v", err)
	}
	if err := idem.Delete(ctx, key); err != nil {
		t.Fatalf("Delete() error = %v", err)
	}

	acquired, storedHash, storedBody, err := idem.Begin(ctx, key)
	if err != nil {
		t.Fatalf("Begin() after Delete error = %v", err)
	}
	if acquired {
		t.Fatal("Begin() after Delete acquired = true, want replay")
	}
	if storedHash != "hash" || !bytes.Equal(storedBody, body) {
		t.Fatalf("stored response = %q/%q, want hash/body", storedHash, storedBody)
	}
}

func TestIdemRedisUnavailable(t *testing.T) {
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("miniredis.Run() error = %v", err)
	}
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() {
		_ = client.Close()
	})
	idem := NewIdem(client)
	mr.Close()

	if _, _, _, err := idem.Begin(context.Background(), "key"); err == nil {
		t.Fatal("Begin() error = nil after Redis close")
	}
	if err := idem.Store(context.Background(), "key", "hash", []byte("body")); err == nil {
		t.Fatal("Store() error = nil after Redis close")
	}
	if err := idem.Delete(context.Background(), "key"); err == nil {
		t.Fatal("Delete() error = nil after Redis close")
	}
}

func TestIdemNilClient(t *testing.T) {
	idem := NewIdem(nil)
	if _, _, _, err := idem.Begin(context.Background(), "key"); err == nil {
		t.Fatal("Begin() error = nil with nil client")
	}
	if err := idem.Store(context.Background(), "key", "hash", nil); err == nil {
		t.Fatal("Store() error = nil with nil client")
	}
	if err := idem.Delete(context.Background(), "key"); err == nil {
		t.Fatal("Delete() error = nil with nil client")
	}
}

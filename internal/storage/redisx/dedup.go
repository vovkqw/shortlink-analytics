package redisx

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

const defaultDedupTTL = 24 * time.Hour

// Dedup checks and marks processed click events in Redis.
type Dedup struct {
	client *redis.Client
	ttl    time.Duration
}

// NewDedup returns an event deduplication store.
func NewDedup(client *redis.Client, ttl time.Duration) *Dedup {
	if ttl <= 0 {
		ttl = defaultDedupTTL
	}
	return &Dedup{client: client, ttl: ttl}
}

// Seen reports whether an event was already marked as processed.
func (d *Dedup) Seen(ctx context.Context, eventID uuid.UUID) (bool, error) {
	exists, err := d.client.Exists(ctx, dedupKey(eventID)).Result()
	if err != nil {
		return false, fmt.Errorf("dedup seen: %w", err)
	}
	return exists > 0, nil
}

// Mark records an event as processed using SET NX with the dedup TTL.
func (d *Dedup) Mark(ctx context.Context, eventID uuid.UUID) error {
	if err := d.client.SetNX(ctx, dedupKey(eventID), 1, d.ttl).Err(); err != nil {
		return fmt.Errorf("dedup mark: %w", err)
	}
	return nil
}

func dedupKey(eventID uuid.UUID) string {
	return "dedup:" + eventID.String()
}

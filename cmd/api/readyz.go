package main

import (
	"context"
	"net/http"

	"github.com/redis/go-redis/v9"
	"github.com/vovkqw/shortlink-analytics/internal/health"
)

// pinger is the subset of a dependency client used by the readiness check.
type pinger = health.Pinger

// redisPinger adapts go-redis to the pinger interface.
type redisPinger struct {
	client *redis.Client
}

func (p redisPinger) Ping(ctx context.Context) error {
	return p.client.Ping(ctx).Err()
}

func readyz(db, cache pinger) http.HandlerFunc {
	return health.Readyz(db, cache)
}

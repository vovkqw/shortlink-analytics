// Package redisx provides a Redis client and a cache for short links.
package redisx

import (
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/logging"
)

// Option customizes the Redis client options before the client is created.
type Option func(*redis.Options)

// WithPoolSize overrides the Redis connection pool size.
// Non-positive values leave the default unchanged.
func WithPoolSize(n int) Option {
	return func(opts *redis.Options) {
		if n > 0 {
			opts.PoolSize = n
		}
	}
}

// New returns a Redis client. It does not ping Redis, so the application can
// start while Redis is unavailable; readiness reports the failure separately.
func New(addr, password string, opts ...Option) (*redis.Client, error) {
	if addr == "" {
		return nil, errors.New("redis address is empty")
	}

	// go-redis writes plain-text lines to stderr by default; the service logs
	// cache errors as structured JSON instead.
	logging.Disable()

	options := &redis.Options{
		Addr:         addr,
		Password:     password,
		DialTimeout:  time.Second,
		ReadTimeout:  500 * time.Millisecond,
		WriteTimeout: 500 * time.Millisecond,
		MaxRetries:   -1, // disable retries; go-redis normalizes -1 to zero
		PoolSize:     20,
		ClientName:   "shortlink-analytics",
	}
	for _, opt := range opts {
		opt(options)
	}

	return redis.NewClient(options), nil
}

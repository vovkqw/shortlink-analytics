// Package postgres provides PostgreSQL connection pooling for the service.
package postgres

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	maxConns          = 10
	minConns          = 2
	healthCheckPeriod = 30 * time.Second
)

var (
	errInvalidDSN = errors.New("postgres: invalid DATABASE_URL")
	errCreatePool = errors.New("postgres: cannot create connection pool")
)

// Option customizes the PostgreSQL pool configuration before it is created.
type Option func(*pgxpool.Config)

// WithPoolSize overrides the pool's maximum and minimum connection counts.
// A non-positive maximum and a negative minimum leave the default unchanged;
// zero minimum is valid and disables pre-warmed connections.
func WithPoolSize(maxCount, minCount int) Option {
	return func(cfg *pgxpool.Config) {
		if maxCount > 0 {
			cfg.MaxConns = boundedConns(maxCount)
		}
		if minCount >= 0 {
			cfg.MinConns = boundedConns(minCount)
		}
	}
}

// boundedConns clamps a pool size to pgxpool's int32 range.
func boundedConns(n int) int32 {
	if n > math.MaxInt32 {
		return math.MaxInt32
	}
	return int32(n) //nolint:gosec // n is clamped to math.MaxInt32 above
}

// New creates a PostgreSQL connection pool without establishing a connection.
// Connection failures are reported by readiness checks rather than at startup.
func New(ctx context.Context, dsn string, opts ...Option) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		// Do not wrap the original error: it may contain the DSN with credentials.
		return nil, errInvalidDSN
	}

	cfg.MaxConns = maxConns
	cfg.MinConns = minConns
	for _, opt := range opts {
		opt(cfg)
	}
	cfg.HealthCheckPeriod = healthCheckPeriod
	if cfg.ConnConfig.RuntimeParams == nil {
		cfg.ConnConfig.RuntimeParams = make(map[string]string)
	}
	cfg.ConnConfig.RuntimeParams["timezone"] = "UTC"

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		// Do not wrap the original error: it may contain connection details.
		return nil, errCreatePool
	}

	return pool, nil
}

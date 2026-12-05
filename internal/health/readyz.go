// Package health provides HTTP health and readiness handlers.
package health

import (
	"context"
	"fmt"
	"net/http"
	"time"
)

const (
	readyzPostgresTimeout = 500 * time.Millisecond
	readyzRedisTimeout    = 300 * time.Millisecond
)

// Pinger checks whether a dependency is reachable.
type Pinger interface {
	Ping(context.Context) error
}

// Readyz returns a readiness handler that checks PostgreSQL and Redis.
// Dependency errors are never exposed in the response body.
func Readyz(db, cache Pinger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		postgresCtx, cancelPostgres := context.WithTimeout(r.Context(), readyzPostgresTimeout)
		postgresUp := db.Ping(postgresCtx) == nil
		cancelPostgres()

		redisCtx, cancelRedis := context.WithTimeout(r.Context(), readyzRedisTimeout)
		redisUp := cache.Ping(redisCtx) == nil
		cancelRedis()

		status := http.StatusOK
		overall := "ok"
		postgresState := "up"
		redisState := "up"

		if !postgresUp {
			postgresState = "down"
		}
		if !redisUp {
			redisState = "down"
		}
		if !postgresUp || !redisUp {
			status = http.StatusServiceUnavailable
			overall = "unavailable"
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = fmt.Fprintf(w,
			`{"status":%q,"checks":{"postgres":%q,"redis":%q}}`,
			overall, postgresState, redisState,
		)
	}
}

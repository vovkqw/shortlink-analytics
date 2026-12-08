//go:build integration

package postgres

import (
	"context"
	"testing"
	"time"
)

func TestPoolNoLeak(t *testing.T) {
	env := newRepoTestEnv(t)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	for i := 0; i < 100; i++ {
		pingCtx, pingCancel := context.WithTimeout(ctx, time.Second)
		err := env.pool.Ping(pingCtx)
		pingCancel()
		if err != nil {
			t.Fatalf("Ping() #%d error = %v", i+1, err)
		}
	}

	acquired := env.pool.Stat().AcquiredConns()
	t.Logf("AcquiredConns=%d", acquired)
	if acquired != 0 {
		t.Fatalf("AcquiredConns() = %d, want 0", acquired)
	}
}

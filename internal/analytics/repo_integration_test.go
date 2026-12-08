//go:build integration

package analytics

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/google/uuid"
	"github.com/vovkqw/shortlink-analytics/internal/config"
	"github.com/vovkqw/shortlink-analytics/internal/events"
)

func integrationConfig(t *testing.T) config.Config {
	t.Helper()
	return testClickHouseConfig
}

func openIntegrationConn(t *testing.T) clickhouse.Conn {
	t.Helper()

	conn, err := New(context.Background(), integrationConfig(t))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := conn.Ping(ctx); err != nil {
		t.Fatalf("Ping() error = %v", err)
	}

	return conn
}

func testCode(prefix string) string {
	suffix := strings.ReplaceAll(uuid.New().String(), "-", "")[:12]
	return prefix + suffix
}

func testEvents(code string, n int) []events.ClickEvent {
	base := time.Now().UTC().Truncate(time.Millisecond)
	evs := make([]events.ClickEvent, n)
	for i := range evs {
		evs[i] = events.ClickEvent{
			SchemaVersion: events.SchemaVersion,
			EventID:       uuid.New(),
			Code:          code,
			ClickedAt:     base.Add(time.Duration(i) * time.Millisecond),
			IPHash:        fmt.Sprintf("%064x", i+1),
			UserAgent:     "test-agent",
			Referer:       "https://example.com/fixture",
			Device:        "desktop",
		}
	}
	return evs
}

func countClicks(t *testing.T, conn clickhouse.Conn, query, code string) uint64 {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var count uint64
	if err := conn.QueryRow(ctx, query, code).Scan(&count); err != nil {
		t.Fatalf("count query error = %v", err)
	}
	return count
}

func deleteTestCode(t *testing.T, conn clickhouse.Conn, code string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := conn.Exec(ctx,
		"ALTER TABLE clicks DELETE WHERE link_code = ? SETTINGS mutations_sync = 2",
		code,
	); err != nil {
		t.Errorf("cleanup: delete code %q: %v", code, err)
	}
}

func TestInsertBatch(t *testing.T) {
	conn := openIntegrationConn(t)
	repo := NewRepo(conn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	code := testCode("fixture")
	evs := testEvents(code, 10)

	cleanup := func() {
		deleteTestCode(t, conn, code)
	}
	t.Cleanup(cleanup)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := repo.InsertBatch(ctx, evs); err != nil {
		t.Fatalf("first InsertBatch() error = %v", err)
	}
	if got := countClicks(t, conn, "SELECT count() FROM clicks WHERE link_code = ?", code); got != 10 {
		t.Fatalf("raw count after first insert = %d, want 10", got)
	} else {
		t.Logf("raw count after first insert = %d", got)
	}

	if err := repo.InsertBatch(ctx, evs); err != nil {
		t.Fatalf("second InsertBatch() error = %v", err)
	}
	// Raw count depends on background merges, so it is logged but not asserted.
	// The deterministic criterion is the FINAL count below.
	raw := countClicks(t, conn, "SELECT count() FROM clicks WHERE link_code = ?", code)
	t.Logf("raw count after duplicate insert = %d (merge-dependent, not asserted)", raw)
	if got := countClicks(t, conn, "SELECT count() FROM clicks FINAL WHERE link_code = ?", code); got != 10 {
		t.Fatalf("FINAL count after duplicate insert = %d, want 10", got)
	} else {
		t.Logf("FINAL count after duplicate insert = %d", got)
	}

	cleanup()
	if got := countClicks(t, conn, "SELECT count() FROM clicks WHERE link_code = ?", code); got != 0 {
		t.Fatalf("raw count after cleanup = %d, want 0", got)
	} else {
		t.Logf("raw count after cleanup = %d", got)
	}
	if got := countClicks(t, conn, "SELECT count() FROM clicks FINAL WHERE link_code = ?", code); got != 0 {
		t.Fatalf("FINAL count after cleanup = %d, want 0", got)
	} else {
		t.Logf("FINAL count after cleanup = %d", got)
	}
}

func TestInsertBatchTimeout(t *testing.T) {
	conn := openIntegrationConn(t)
	repo := NewRepo(conn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	code := testCode("timeoutfixture")
	evs := testEvents(code, 1)

	cleanup := func() {
		deleteTestCode(t, conn, code)
	}
	t.Cleanup(cleanup)

	ctx, cancel := context.WithTimeout(context.Background(), time.Nanosecond)
	defer cancel()

	started := time.Now()
	err := repo.InsertBatch(ctx, evs)
	elapsed := time.Since(started)

	if err == nil {
		t.Fatal("InsertBatch() error = nil, want context deadline error")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("InsertBatch() error = %v, want context.DeadlineExceeded", err)
	}
	if elapsed >= 2*time.Second {
		t.Fatalf("InsertBatch() elapsed = %v, want < 2s", elapsed)
	}
	t.Logf("timeout elapsed = %v, error = %v", elapsed, err)
	if got := countClicks(t, conn, "SELECT count() FROM clicks WHERE link_code = ?", code); got != 0 {
		t.Fatalf("row count after timeout = %d, want 0", got)
	} else {
		t.Logf("row count after timeout = %d", got)
	}

	cleanup()
	if got := countClicks(t, conn, "SELECT count() FROM clicks WHERE link_code = ?", code); got != 0 {
		t.Fatalf("raw count after cleanup = %d, want 0", got)
	}
}

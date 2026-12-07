package analytics

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/google/uuid"
	"github.com/vovkqw/shortlink-analytics/internal/events"
)

func testEvent() events.ClickEvent {
	return events.ClickEvent{
		SchemaVersion: events.SchemaVersion,
		EventID:       uuid.New(),
		Code:          "fixturetest",
		ClickedAt:     time.Now().UTC(),
		IPHash:        strings.Repeat("a", 64),
		UserAgent:     "sentinel-user-agent",
		Referer:       "sentinel-referer",
		Device:        "desktop",
	}
}

func TestInsertBatchEmpty(t *testing.T) {
	tests := []struct {
		name string
		evs  []events.ClickEvent
	}{
		{name: "nil"},
		{name: "empty", evs: []events.ClickEvent{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var logBuf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&logBuf, nil))
			repo := NewRepo(nil, logger)

			if err := repo.InsertBatch(context.Background(), tt.evs); err != nil {
				t.Fatalf("InsertBatch() error = %v, want nil", err)
			}
			if logBuf.Len() != 0 {
				t.Fatalf("log is not empty: %q", logBuf.String())
			}
		})
	}
}

func TestInsertBatchNilConnection(t *testing.T) {
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	repo := NewRepo(nil, logger)
	event := testEvent()

	err := repo.InsertBatch(context.Background(), []events.ClickEvent{event})
	if err == nil {
		t.Fatal("InsertBatch() error = nil, want nil connection error")
	}
	if !strings.Contains(err.Error(), "analytics: insert batch:") ||
		!strings.Contains(err.Error(), "connection is nil") {
		t.Fatalf("InsertBatch() error = %q, want wrapped connection error", err)
	}

	logged := logBuf.String()
	if !strings.Contains(logged, "clickhouse insert batch failed") {
		t.Fatalf("log does not contain insert failure: %q", logged)
	}
	if !strings.Contains(logged, "rows=1") {
		t.Fatalf("log does not contain rows count: %q", logged)
	}
	for _, sensitive := range []string{event.IPHash, event.UserAgent, event.Referer, event.EventID.String()} {
		if strings.Contains(logged, sensitive) {
			t.Fatalf("log exposes sensitive event field %q: %q", sensitive, logged)
		}
	}
}

func TestInsertBatchConnectionError(t *testing.T) {
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr:         []string{"127.0.0.1:1"},
		DialTimeout:  250 * time.Millisecond,
		MaxOpenConns: 1,
	})
	if err != nil {
		t.Fatalf("clickhouse.Open() error = %v, want lazy connection", err)
	}
	defer func() {
		_ = conn.Close()
	}()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	repo := NewRepo(conn, logger)
	event := testEvent()

	err = repo.InsertBatch(context.Background(), []events.ClickEvent{event})
	if err == nil {
		t.Fatal("InsertBatch() error = nil, want connection error")
	}
	if !strings.Contains(err.Error(), "analytics: insert batch: prepare:") {
		t.Fatalf("InsertBatch() error = %q, want prepare wrapper", err)
	}

	logged := logBuf.String()
	if !strings.Contains(logged, "clickhouse insert batch failed") {
		t.Fatalf("log does not contain insert failure: %q", logged)
	}
	for _, sensitive := range []string{event.IPHash, event.UserAgent, event.Referer, event.EventID.String()} {
		if strings.Contains(logged, sensitive) {
			t.Fatalf("log exposes sensitive event field %q: %q", sensitive, logged)
		}
	}
}

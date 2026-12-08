//go:build integration

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"github.com/vovkqw/shortlink-analytics/internal/api"
	"github.com/vovkqw/shortlink-analytics/internal/events"
)

func TestE2E(t *testing.T) {
	app := newTestApp(t)
	ctx := context.Background()

	// 1. Create a short link through the public API.
	createStatus, createRaw, err := app.request(
		http.MethodPost,
		"/api/v1/links",
		[]byte(`{"url":"https://example.com/e2e"}`),
	)
	if err != nil {
		t.Fatalf("create link request: %v", err)
	}
	if createStatus != http.StatusCreated {
		t.Fatalf("create link status = %d, want 201, body = %s", createStatus, createRaw)
	}

	var created api.CreateLinkResponse
	if err := json.Unmarshal(createRaw, &created); err != nil {
		t.Fatalf("decode create link response: %v", err)
	}
	if created.Code == "" {
		t.Fatal("create link response code is empty")
	}
	if created.TargetURL != "https://example.com/e2e" {
		t.Fatalf("create link target_url = %q, want %q", created.TargetURL, "https://example.com/e2e")
	}

	// 2. Follow the redirect without following the Location header.
	redirectReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, app.server.URL+"/r/"+created.Code, nil)
	if err != nil {
		t.Fatalf("build redirect request: %v", err)
	}
	redirectReq.Header.Set("Referer", "https://ref.example/source")
	redirectReq.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64)")

	redirectStart := time.Now()
	redirectResp, err := app.client.Do(redirectReq)
	if err != nil {
		t.Fatalf("redirect request: %v", err)
	}
	redirectElapsed := time.Since(redirectStart)
	_ = redirectResp.Body.Close()

	if redirectResp.StatusCode != http.StatusFound {
		t.Fatalf("redirect status = %d, want 302", redirectResp.StatusCode)
	}
	if location := redirectResp.Header.Get("Location"); location != created.TargetURL {
		t.Fatalf("redirect Location = %q, want %q", location, created.TargetURL)
	}
	t.Logf("redirect responded with 302 in %s", redirectElapsed)

	published, ok := app.capture.lastEvent()
	if !ok {
		t.Fatal("redirect publisher did not capture an event")
	}
	if published.Code != created.Code {
		t.Fatalf("published event code = %q, want %q", published.Code, created.Code)
	}
	if published.EventID == uuid.Nil {
		t.Fatal("published event id is zero")
	}

	// 3. Read the click event from Kafka with an independent consumer group.
	verifyReader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        []string{e2eKafkaBroker},
		GroupID:        "e2e-verify-" + strings.ReplaceAll(uuid.NewString(), "-", ""),
		Topic:          app.topic,
		MinBytes:       1,
		MaxBytes:       10 << 20,
		CommitInterval: 0,
		StartOffset:    kafka.FirstOffset,
		MaxWait:        100 * time.Millisecond,
	})
	readCtx, cancelRead := context.WithTimeout(ctx, 10*time.Second)
	msg, err := verifyReader.ReadMessage(readCtx)
	cancelRead()
	if err != nil {
		_ = verifyReader.Close()
		t.Fatalf("read click event from kafka: %v", err)
	}
	if err := verifyReader.Close(); err != nil {
		t.Errorf("close verification reader: %v", err)
	}

	var consumed events.ClickEvent
	if err := json.Unmarshal(msg.Value, &consumed); err != nil {
		t.Fatalf("decode click event: %v", err)
	}
	if consumed.EventID != published.EventID {
		t.Fatalf("kafka event id = %s, want %s", consumed.EventID, published.EventID)
	}
	if consumed.Code != published.Code {
		t.Fatalf("kafka event code = %q, want %q", consumed.Code, published.Code)
	}
	t.Logf("kafka click event verified: event_id=%s code=%s", consumed.EventID, consumed.Code)

	// 4. Wait until the consumer writes the click to ClickHouse.
	chStart := time.Now()
	eventually(t, 10*time.Second, 50*time.Millisecond, "click row in clickhouse", func() error {
		count, countErr := app.countClicks(ctx, created.Code)
		if countErr != nil {
			return countErr
		}
		if count != 1 {
			return fmt.Errorf("clicks = %d, want 1", count)
		}
		return nil
	})
	chElapsed := time.Since(chStart)
	t.Logf("clickhouse click row became visible after %s", chElapsed)
	if chElapsed > 5*time.Second {
		t.Fatalf("clickhouse click row took %s, want <= 5s", chElapsed)
	}

	// 5. Stats API reports exactly one click.
	stats, err := app.getStats(created.Code)
	if err != nil {
		t.Fatalf("get stats: %v", err)
	}
	if stats.TotalClicks != 1 {
		t.Fatalf("stats total_clicks = %d, want 1", stats.TotalClicks)
	}

	// 6. The consumer marks the event as processed in Redis.
	eventually(t, 10*time.Second, 50*time.Millisecond, "dedup event marked", func() error {
		seen, seenErr := app.dedup.Seen(ctx, published.EventID)
		if seenErr != nil {
			return seenErr
		}
		if !seen {
			return fmt.Errorf("event %s is not marked yet", published.EventID)
		}
		return nil
	})

	// 7. Publish the same event again; it must be skipped by deduplication.
	publishDuplicate(t, app.topic, published)
	eventually(t, 10*time.Second, 50*time.Millisecond, "dedup skipped metric", func() error {
		if skipped := app.metrics.dedupSkipped.Load(); skipped < 1 {
			return fmt.Errorf("dedup skipped = %d, want >= 1", skipped)
		}
		return nil
	})

	count, err := app.countClicks(ctx, created.Code)
	if err != nil {
		t.Fatalf("clickhouse count after duplicate: %v", err)
	}
	if count != 1 {
		t.Fatalf("clickhouse clicks after duplicate = %d, want 1", count)
	}

	stats, err = app.getStats(created.Code)
	if err != nil {
		t.Fatalf("get stats after duplicate: %v", err)
	}
	if stats.TotalClicks != 1 {
		t.Fatalf("stats total_clicks after duplicate = %d, want 1", stats.TotalClicks)
	}

	t.Logf("dedup skipped duplicate; clickhouse rows=%d stats_total_clicks=%d", count, stats.TotalClicks)
}

func TestE2E_PoisonMessage(t *testing.T) {
	app := newTestApp(t)
	ctx := context.Background()

	publishRawMessage(t, app.topic, []byte("{not-json"))

	eventually(t, 10*time.Second, 50*time.Millisecond, "poison metric", func() error {
		if poison := app.metrics.poison.Load(); poison < 1 {
			return fmt.Errorf("poison = %d, want >= 1", poison)
		}
		return nil
	})

	createStatus, createRaw, err := app.request(
		http.MethodPost,
		"/api/v1/links",
		[]byte(`{"url":"https://example.com/e2e-poison"}`),
	)
	if err != nil {
		t.Fatalf("create link after poison: %v", err)
	}
	if createStatus != http.StatusCreated {
		t.Fatalf("create status = %d, want 201, body = %s", createStatus, createRaw)
	}
	var created api.CreateLinkResponse
	if err := json.Unmarshal(createRaw, &created); err != nil {
		t.Fatalf("decode create response: %v", err)
	}

	redirectReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, app.server.URL+"/r/"+created.Code, nil)
	if err != nil {
		t.Fatalf("build redirect request: %v", err)
	}
	redirectResp, err := app.client.Do(redirectReq)
	if err != nil {
		t.Fatalf("redirect after poison: %v", err)
	}
	_ = redirectResp.Body.Close()
	if redirectResp.StatusCode != http.StatusFound {
		t.Fatalf("redirect status = %d, want 302", redirectResp.StatusCode)
	}

	eventually(t, 10*time.Second, 50*time.Millisecond, "click after poison", func() error {
		count, countErr := app.countClicks(ctx, created.Code)
		if countErr != nil {
			return countErr
		}
		if count != 1 {
			return fmt.Errorf("clicks = %d, want 1", count)
		}
		return nil
	})

	stats, err := app.getStats(created.Code)
	if err != nil {
		t.Fatalf("stats after poison: %v", err)
	}
	if stats.TotalClicks != 1 {
		t.Fatalf("stats total_clicks = %d, want 1", stats.TotalClicks)
	}
	if poison := app.metrics.poison.Load(); poison < 1 {
		t.Fatalf("poison = %d, want >= 1", poison)
	}
}

func publishRawMessage(t *testing.T, topic string, value []byte) {
	t.Helper()

	writer := &kafka.Writer{
		Addr:         kafka.TCP(e2eKafkaBroker),
		Topic:        topic,
		RequiredAcks: kafka.RequireAll,
		Async:        false,
		BatchSize:    1,
		BatchTimeout: 10 * time.Millisecond,
		MaxAttempts:  1,
	}
	defer func() {
		if err := writer.Close(); err != nil {
			t.Errorf("close raw writer: %v", err)
		}
	}()

	writeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := writer.WriteMessages(writeCtx, kafka.Message{Value: value}); err != nil {
		t.Fatalf("publish raw message: %v", err)
	}
}

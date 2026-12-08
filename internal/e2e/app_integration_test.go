//go:build integration

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
	"github.com/vovkqw/shortlink-analytics/internal/analytics"
	"github.com/vovkqw/shortlink-analytics/internal/api"
	"github.com/vovkqw/shortlink-analytics/internal/consumer"
	"github.com/vovkqw/shortlink-analytics/internal/events"
	"github.com/vovkqw/shortlink-analytics/internal/link"
	"github.com/vovkqw/shortlink-analytics/internal/redirect"
	storagepostgres "github.com/vovkqw/shortlink-analytics/internal/storage/postgres"
	"github.com/vovkqw/shortlink-analytics/internal/storage/redisx"
)

const (
	e2eAPIKey    = "e2e-api-key" //nolint:gosec // test-only API key
	e2eIPHashKey = "0123456789abcdef0123456789abcdef"
)

type testApp struct {
	t      *testing.T
	logger *slog.Logger

	topic         string
	probeTopic    string
	topicsCreated bool
	group         string
	adminConn     *kafka.Conn
	producer      *events.Producer
	capture       *capturePublisher
	reader        *kafka.Reader
	consumer      *consumer.Consumer
	cancelCons    context.CancelFunc
	consDone      chan error
	metrics       *testMetrics
	dedup         *redisx.Dedup

	pgPool      *pgxpool.Pool
	redisClient *redis.Client
	chConn      clickhouse.Conn

	server *httptest.Server
	client *http.Client
}

// capturePublisher records the last event and delegates publication.
type capturePublisher struct {
	mu       sync.Mutex
	last     events.ClickEvent
	has      bool
	delegate api.Publisher
}

func (p *capturePublisher) Publish(ctx context.Context, event events.ClickEvent) bool {
	p.mu.Lock()
	p.last = event
	p.has = true
	p.mu.Unlock()

	if p.delegate == nil {
		return false
	}
	return p.delegate.Publish(ctx, event)
}

func (p *capturePublisher) lastEvent() (events.ClickEvent, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.last, p.has
}

// testMetrics counts deduplicated messages; the remaining methods are no-ops.
type testMetrics struct {
	dedupSkipped atomic.Int64
	poison       atomic.Int64
}

func (m *testMetrics) AddConsumed(int)      {}
func (m *testMetrics) ObserveBatchSize(int) {}
func (m *testMetrics) AddDedupSkipped()     { m.dedupSkipped.Add(1) }
func (m *testMetrics) AddDedupError()       {}
func (m *testMetrics) AddPoison()           { m.poison.Add(1) }
func (m *testMetrics) AddInsertError()      {}

func newTestApp(t *testing.T) *testApp {
	t.Helper()

	app := &testApp{
		t:       t,
		logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
		topic:   "link.clicks.e2e." + strings.ReplaceAll(uuid.NewString(), "-", ""),
		group:   "e2e-consumer-" + strings.ReplaceAll(uuid.NewString(), "-", ""),
		metrics: &testMetrics{},
		client: &http.Client{
			Timeout: 10 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
	app.registerCleanup()

	ctx := context.Background()

	pool, err := storagepostgres.New(ctx, e2ePostgresDSN)
	if err != nil {
		t.Fatalf("new postgres pool: %v", err)
	}
	app.pgPool = pool
	linkRepo := storagepostgres.NewLinkRepository(pool)

	redisClient, err := redisx.New(e2eRedisAddr, "")
	if err != nil {
		t.Fatalf("new redis client: %v", err)
	}
	app.redisClient = redisClient
	flushCtx, cancelFlush := context.WithTimeout(ctx, 5*time.Second)
	err = redisClient.FlushDB(flushCtx).Err()
	cancelFlush()
	if err != nil {
		t.Fatalf("flush redis: %v", err)
	}

	chConn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{e2eClickHouseAddr},
		Auth: clickhouse.Auth{Database: "analytics", Username: "default", Password: "default"},
	})
	if err != nil {
		t.Fatalf("open clickhouse: %v", err)
	}
	app.chConn = chConn
	pingCtx, cancelPing := context.WithTimeout(ctx, 10*time.Second)
	err = chConn.Ping(pingCtx)
	cancelPing()
	if err != nil {
		t.Fatalf("ping clickhouse: %v", err)
	}
	if err := truncateClickHouse(ctx, chConn); err != nil {
		t.Fatalf("truncate clickhouse: %v", err)
	}

	adminConn, err := kafka.Dial("tcp", e2eKafkaBroker)
	if err != nil {
		t.Fatalf("dial kafka: %v", err)
	}
	app.adminConn = adminConn
	app.probeTopic = app.topic + ".probe"
	if err := adminConn.CreateTopics(
		kafka.TopicConfig{
			Topic:             app.topic,
			NumPartitions:     1,
			ReplicationFactor: 1,
		},
		kafka.TopicConfig{
			Topic:             app.probeTopic,
			NumPartitions:     1,
			ReplicationFactor: 1,
		},
	); err != nil {
		t.Fatalf("create topics %q and %q: %v", app.topic, app.probeTopic, err)
	}
	app.topicsCreated = true
	eventually(t, 10*time.Second, 50*time.Millisecond, "topic metadata", func() error {
		partitions, readErr := adminConn.ReadPartitions(app.topic)
		if readErr != nil {
			return readErr
		}
		if len(partitions) != 1 {
			return fmt.Errorf("partitions = %d, want 1", len(partitions))
		}
		if partitions[0].Error != nil {
			return fmt.Errorf("partition error: %w", partitions[0].Error)
		}
		if partitions[0].Leader.Host == "" {
			return errors.New("partition leader is not assigned yet")
		}
		return nil
	})

	waitTopicProduceReady(t, app.probeTopic)

	producer := events.NewProducer(events.ProducerConfig{
		Brokers:       []string{e2eKafkaBroker},
		Topic:         app.topic,
		Batch:         1,
		FlushInterval: 15 * time.Millisecond,
	}, nil, app.logger)
	app.producer = producer
	app.capture = &capturePublisher{delegate: producer}

	linkSvc := link.NewService(linkRepo, 0)
	redirectSvc := redirect.NewService(
		linkRepo,
		redisx.NewCache(redisClient),
		time.Minute,
		app.logger,
		nil,
	)
	analyticsRepo := analytics.NewRepo(chConn, app.logger)
	app.dedup = redisx.NewDedup(redisClient, 0)

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        []string{e2eKafkaBroker},
		GroupID:        app.group,
		Topic:          app.topic,
		MinBytes:       1,
		MaxBytes:       10 << 20,
		CommitInterval: 0,
		StartOffset:    kafka.FirstOffset,
		MaxWait:        100 * time.Millisecond,
	})
	app.reader = reader

	consumerSvc := consumer.New(reader, analyticsRepo, consumer.Options{
		BatchSize:       10,
		FlushInterval:   20 * time.Millisecond,
		ShutdownTimeout: 3 * time.Second,
		Dedup:           app.dedup,
	}, app.metrics, app.logger)
	app.consumer = consumerSvc

	consumerCtx, cancelConsumer := context.WithCancel(context.Background())
	app.cancelCons = cancelConsumer
	app.consDone = make(chan error, 1)
	go func() {
		app.consDone <- consumerSvc.Run(consumerCtx)
	}()

	eventually(t, 5*time.Second, 25*time.Millisecond, "consumer healthy", func() error {
		if !consumerSvc.Healthy() {
			return errors.New("consumer is not healthy")
		}
		return nil
	})

	health := func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}
	app.server = httptest.NewServer(api.NewRouter(api.Deps{
		Logger:        app.logger,
		Links:         linkSvc,
		Idempotency:   redisx.NewIdem(redisClient),
		LinkLookup:    linkSvc,
		Stats:         analyticsRepo,
		Redirects:     redirectSvc,
		Publisher:     app.capture,
		IPHashKey:     e2eIPHashKey,
		APIKey:        e2eAPIKey,
		PublicBaseURL: "http://e2e.local",
		Health:        health,
		Ready:         health,
	}))
	return app
}

// registerCleanup installs one ordered cleanup for every resource of the app.
func (a *testApp) registerCleanup() {
	a.t.Cleanup(func() {
		if a.server != nil {
			a.server.Close()
		}

		if a.producer != nil {
			closeCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			if err := a.producer.Close(closeCtx); err != nil {
				a.t.Errorf("cleanup: producer close: %v", err)
			}
			cancel()
		}

		if a.cancelCons != nil {
			a.cancelCons()
		}
		if a.consDone != nil {
			select {
			case err := <-a.consDone:
				if err != nil && !errors.Is(err, context.Canceled) {
					a.t.Errorf("cleanup: consumer run: %v", err)
				}
			case <-time.After(5 * time.Second):
				a.t.Errorf("cleanup: consumer did not stop within 5s")
			}
		}

		if a.reader != nil {
			if err := a.reader.Close(); err != nil {
				a.t.Errorf("cleanup: reader close: %v", err)
			}
		}

		if a.adminConn != nil {
			if a.topicsCreated {
				topics := []string{a.topic}
				if a.probeTopic != "" {
					topics = append(topics, a.probeTopic)
				}
				if err := a.adminConn.DeleteTopics(topics...); err != nil {
					a.t.Errorf("cleanup: delete topics: %v", err)
				}
			}
			if err := a.adminConn.Close(); err != nil {
				a.t.Errorf("cleanup: close kafka admin connection: %v", err)
			}
		}

		if a.chConn != nil {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			if err := truncateClickHouse(cleanupCtx, a.chConn); err != nil {
				a.t.Errorf("cleanup: %v", err)
			}
			cancel()
			if err := a.chConn.Close(); err != nil {
				a.t.Errorf("cleanup: close clickhouse: %v", err)
			}
		}

		if a.redisClient != nil {
			if err := a.redisClient.Close(); err != nil {
				a.t.Errorf("cleanup: close redis: %v", err)
			}
		}

		if a.pgPool != nil {
			a.pgPool.Close()
		}
	})
}

// waitTopicProduceReady waits until a newly created topic accepts produce
// requests. Metadata may report a leader before the partition is ready to
// accept writes, so an actual write is the only reliable readiness check.
func waitTopicProduceReady(t *testing.T, topic string) {
	t.Helper()

	eventually(t, 10*time.Second, 100*time.Millisecond, "topic produce readiness", func() error {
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
			_ = writer.Close()
		}()

		writeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		return writer.WriteMessages(writeCtx, kafka.Message{Value: []byte("readiness")})
	})
}

func truncateClickHouse(ctx context.Context, conn clickhouse.Conn) error {
	truncCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	for _, table := range []string{"analytics.clicks", "analytics.clicks_hourly"} {
		if err := conn.Exec(truncCtx, "TRUNCATE TABLE "+table); err != nil {
			return fmt.Errorf("truncate %s: %w", table, err)
		}
	}
	return nil
}

// request performs an authenticated API request and returns status and body.
func (a *testApp) request(method, path string, body []byte) (int, []byte, error) {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}

	req, err := http.NewRequestWithContext(context.Background(), method, a.server.URL+path, reader)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("X-API-Key", e2eAPIKey)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := a.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil, err
	}
	return resp.StatusCode, raw, nil
}

func (a *testApp) getStats(code string) (api.StatsResponse, error) {
	status, raw, err := a.request(http.MethodGet, "/api/v1/links/"+url.PathEscape(code)+"/stats", nil)
	if err != nil {
		return api.StatsResponse{}, err
	}
	if status != http.StatusOK {
		return api.StatsResponse{}, fmt.Errorf("status = %d, body = %s", status, raw)
	}

	var stats api.StatsResponse
	if err := json.Unmarshal(raw, &stats); err != nil {
		return api.StatsResponse{}, fmt.Errorf("decode stats: %w", err)
	}
	return stats, nil
}

func (a *testApp) countClicks(ctx context.Context, code string) (uint64, error) {
	var count uint64
	err := a.chConn.QueryRow(ctx,
		`SELECT count() FROM clicks FINAL WHERE link_code = ?`, code,
	).Scan(&count)
	return count, err
}

func publishDuplicate(t *testing.T, topic string, event events.ClickEvent) {
	t.Helper()

	raw, err := json.Marshal(event)
	if err != nil {
		t.Fatalf("marshal duplicate event: %v", err)
	}

	writer := &kafka.Writer{
		Addr:         kafka.TCP(e2eKafkaBroker),
		Topic:        topic,
		RequiredAcks: kafka.RequireAll,
		Async:        false,
		BatchSize:    1,
		BatchTimeout: 10 * time.Millisecond,
	}
	defer func() {
		if err := writer.Close(); err != nil {
			t.Errorf("close duplicate writer: %v", err)
		}
	}()

	writeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := writer.WriteMessages(writeCtx, kafka.Message{
		Key:   []byte(event.Code),
		Value: raw,
	}); err != nil {
		t.Fatalf("publish duplicate event: %v", err)
	}
}

// eventually polls fn until it succeeds or the timeout elapses.
func eventually(t *testing.T, timeout, interval time.Duration, description string, fn func() error) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		err := fn()
		if err == nil {
			return
		}
		lastErr = err

		if time.Now().After(deadline) {
			t.Fatalf("%s: timeout after %s: last error: %v", description, timeout, lastErr)
		}
		time.Sleep(interval)
	}
}

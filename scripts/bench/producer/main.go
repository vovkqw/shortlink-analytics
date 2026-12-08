// Command benchproducer publishes synthetic click events for load tests.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/vovkqw/shortlink-analytics/internal/events"
)

const (
	defaultN       = 1_000_000
	defaultBrokers = "localhost:29092"
	defaultTopic   = "link.clicks"
	defaultBatch   = 1000
	defaultBuffer  = 10_000
	defaultFlush   = 100 * time.Millisecond
	closeTimeout   = 10 * time.Minute

	benchCode      = "benchload"
	benchUserAgent = "Mozilla/5.0 (bench producer)"
	benchReferer   = "https://bench.example/load"
	benchDevice    = "desktop"
	benchIPHash    = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
)

type producerMetrics struct {
	produced atomic.Int64
	errors   atomic.Int64

	mu      sync.Mutex
	dropped map[string]int
}

func newProducerMetrics() *producerMetrics {
	return &producerMetrics{dropped: make(map[string]int)}
}

func (m *producerMetrics) IncProduced() {
	m.produced.Add(1)
}

func (m *producerMetrics) AddDropped(reason string, count int) {
	if count <= 0 {
		return
	}
	m.mu.Lock()
	m.dropped[reason] += count
	m.mu.Unlock()
}

func (m *producerMetrics) IncError() {
	m.errors.Add(1)
}

func (m *producerMetrics) totalDropped() int {
	m.mu.Lock()
	defer m.mu.Unlock()

	total := 0
	for _, count := range m.dropped {
		total += count
	}
	return total
}

func main() {
	os.Exit(run())
}

func run() int {
	n := flag.Int("n", defaultN, "number of click events to produce")
	brokersFlag := flag.String("brokers", defaultBrokers, "comma-separated Kafka brokers")
	topic := flag.String("topic", defaultTopic, "Kafka topic")
	batch := flag.Int("batch", defaultBatch, "producer batch size")
	buffer := flag.Int("buffer", defaultBuffer, "producer queue capacity")
	flush := flag.Duration("flush", defaultFlush, "maximum time to accumulate a batch")
	flag.Parse()

	if *n <= 0 {
		fmt.Fprintln(os.Stderr, "producer: -n must be positive")
		return 1
	}
	if *batch <= 0 {
		fmt.Fprintln(os.Stderr, "producer: -batch must be positive")
		return 1
	}
	if *flush <= 0 {
		fmt.Fprintln(os.Stderr, "producer: -flush must be positive")
		return 1
	}
	if flag.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "producer: unexpected arguments: %v\n", flag.Args())
		return 1
	}

	brokers := parseBrokers(*brokersFlag)
	if len(brokers) == 0 {
		fmt.Fprintln(os.Stderr, "producer: -brokers must contain at least one broker")
		return 1
	}
	if strings.TrimSpace(*topic) == "" {
		fmt.Fprintln(os.Stderr, "producer: -topic must not be empty")
		return 1
	}

	if *buffer <= 0 {
		fmt.Fprintln(os.Stderr, "producer: -buffer must be positive")
		return 1
	}

	metrics := newProducerMetrics()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	producer := events.NewProducer(events.ProducerConfig{
		Brokers:       brokers,
		Topic:         *topic,
		Buffer:        *buffer,
		Batch:         *batch,
		FlushInterval: *flush,
	}, metrics, logger)

	started := time.Now()
	publishFailed := 0
	for i := 0; i < *n; i++ {
		event := events.ClickEvent{
			SchemaVersion: events.SchemaVersion,
			EventID:       uuid.New(),
			Code:          benchCode,
			ClickedAt:     time.Now().UTC().Truncate(time.Millisecond),
			IPHash:        benchIPHash,
			UserAgent:     benchUserAgent,
			Referer:       benchReferer,
			Device:        benchDevice,
		}
		if !producer.Publish(context.Background(), event) {
			publishFailed++
			break
		}
	}

	closeCtx, cancelClose := context.WithTimeout(context.Background(), closeTimeout)
	closeErr := producer.Close(closeCtx)
	cancelClose()
	elapsed := time.Since(started)
	dropped := metrics.totalDropped()
	produced := metrics.produced.Load()

	rate := 0.0
	if seconds := elapsed.Seconds(); seconds > 0 {
		rate = float64(produced) / seconds
	}
	fmt.Printf(
		"produced=%d dropped=%d elapsed=%s events/s=%.0f\n",
		produced, dropped, elapsed.Round(time.Millisecond), rate,
	)

	if closeErr != nil {
		fmt.Fprintf(os.Stderr, "producer: close failed: %v\n", closeErr)
	}
	if dropped > 0 || publishFailed > 0 || closeErr != nil {
		return 1
	}
	return 0
}

func parseBrokers(value string) []string {
	parts := strings.Split(value, ",")
	brokers := make([]string, 0, len(parts))
	for _, part := range parts {
		if broker := strings.TrimSpace(part); broker != "" {
			brokers = append(brokers, broker)
		}
	}
	return brokers
}

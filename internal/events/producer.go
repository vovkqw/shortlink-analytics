package events

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/segmentio/kafka-go"
)

const (
	defaultBuffer        = 10000
	defaultBatch         = 500
	defaultFlushInterval = 100 * time.Millisecond
	kafkaWriteTimeout    = 5 * time.Second
)

// ProducerConfig configures the click event producer.
type ProducerConfig struct {
	Brokers       []string
	Topic         string
	Buffer        int
	Batch         int
	FlushInterval time.Duration
}

// Metrics receives producer counters.
type Metrics interface {
	IncProduced()
	AddDropped(reason string, count int)
	IncError()
}

type writer interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

type queuedEvent struct {
	key   []byte
	value []byte
}

// Producer publishes click events to Kafka asynchronously.
type Producer struct {
	buf     chan queuedEvent
	w       writer
	metrics Metrics
	logger  *slog.Logger

	wg        sync.WaitGroup
	mu        sync.RWMutex
	closed    bool
	closeOnce sync.Once
	closeErr  error
	done      chan struct{}

	pending         atomic.Int64
	shutdownDropped atomic.Bool

	batch         int
	flushInterval time.Duration
}

// NewProducer creates a Kafka writer and starts the background producer.
func NewProducer(cfg ProducerConfig, metrics Metrics, logger *slog.Logger) *Producer {
	w := &kafka.Writer{
		Addr:         kafka.TCP(cfg.Brokers...),
		Topic:        cfg.Topic,
		RequiredAcks: kafka.RequireAll,
		MaxAttempts:  3,
		Balancer:     &kafka.Hash{},
		Async:        false,
	}

	return newProducer(cfg, w, metrics, logger)
}

func newProducer(cfg ProducerConfig, w writer, metrics Metrics, logger *slog.Logger) *Producer {
	if cfg.Buffer <= 0 {
		cfg.Buffer = defaultBuffer
	}
	if cfg.Batch <= 0 {
		cfg.Batch = defaultBatch
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = defaultFlushInterval
	}
	if logger == nil {
		logger = slog.Default()
	}
	if metrics == nil {
		metrics = nopMetrics{}
	}

	p := &Producer{
		buf:           make(chan queuedEvent, cfg.Buffer),
		w:             w,
		metrics:       metrics,
		logger:        logger,
		done:          make(chan struct{}),
		batch:         cfg.Batch,
		flushInterval: cfg.FlushInterval,
	}
	p.wg.Add(1)
	go p.run()
	return p
}

// Publish serializes and queues an event without blocking.
func (p *Producer) Publish(_ context.Context, e ClickEvent) bool {
	raw, err := json.Marshal(e)
	if err != nil {
		// ClickEvent contains only marshalable fields, so this branch is defensive.
		p.logger.Error("click event marshal failed", "error", err)
		p.metrics.AddDropped("marshal_error", 1)
		return false
	}

	p.mu.RLock()
	defer p.mu.RUnlock()

	if p.closed {
		p.metrics.AddDropped("shutdown", 1)
		return false
	}

	p.pending.Add(1)
	select {
	case p.buf <- queuedEvent{key: []byte(e.Code), value: raw}:
		p.metrics.IncProduced()
		return true
	default:
		p.releasePending(1)
		p.metrics.AddDropped("buffer_full", 1)
		return false
	}
}

// Close stops accepting events, drains the buffer and waits for the writer.
func (p *Producer) Close(ctx context.Context) error {
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		close(p.buf)
		p.mu.Unlock()
	})

	select {
	case <-p.done:
		return p.closeErr
	case <-ctx.Done():
		pending := p.pending.Swap(0)
		p.logger.Error("producer shutdown timed out", "pending", pending, "error", ctx.Err())
		if pending > 0 {
			p.shutdownDropped.Store(true)
			p.metrics.AddDropped("shutdown", int(pending))
		}
		return ctx.Err()
	}
}

func (p *Producer) run() {
	defer func() {
		p.wg.Done()
		close(p.done)
	}()

	ticker := time.NewTicker(p.flushInterval)
	defer ticker.Stop()

	batch := make([]kafka.Message, 0, p.batch)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		p.writeBatch(batch)
		batch = batch[:0]
	}

	for {
		select {
		case event, ok := <-p.buf:
			if !ok {
				flush()
				p.closeWriter()
				return
			}
			batch = append(batch, kafka.Message{Key: event.key, Value: event.value})
			if len(batch) >= p.batch {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}

func (p *Producer) writeBatch(msgs []kafka.Message) {
	ctx, cancel := context.WithTimeout(context.Background(), kafkaWriteTimeout)
	defer cancel()

	if err := p.w.WriteMessages(ctx, msgs...); err != nil {
		p.logger.Error("kafka write failed", "messages", len(msgs), "error", err)
		p.releasePending(len(msgs))
		p.metrics.IncError()
		if !p.shutdownDropped.Load() {
			p.metrics.AddDropped("write_error", len(msgs))
		}
		return
	}
	p.releasePending(len(msgs))
}

func (p *Producer) releasePending(n int) {
	if n <= 0 {
		return
	}
	for {
		current := p.pending.Load()
		if current == 0 {
			return
		}
		next := current - int64(n)
		if next < 0 {
			next = 0
		}
		if p.pending.CompareAndSwap(current, next) {
			return
		}
	}
}

func (p *Producer) closeWriter() {
	if err := p.w.Close(); err != nil {
		p.logger.Error("kafka writer close failed", "error", err)
		p.closeErr = err
	}
}

type nopMetrics struct{}

func (nopMetrics) IncProduced()           {}
func (nopMetrics) AddDropped(string, int) {}
func (nopMetrics) IncError()              {}

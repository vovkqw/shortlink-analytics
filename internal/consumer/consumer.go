// Package consumer reads click events from Kafka and writes them to ClickHouse.
package consumer

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"sort"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"github.com/vovkqw/shortlink-analytics/internal/events"
)

const (
	defaultBatchSize       = 1000
	defaultFlushInterval   = time.Second
	defaultShutdownTimeout = 5 * time.Second
	shutdownFlushTimeout   = 3 * time.Second
	defaultRetryAttempts   = 5
	defaultRetryBaseDelay  = 100 * time.Millisecond
	fetchBackoff           = 500 * time.Millisecond
	consumerHealthWindow   = 30 * time.Second
	commitTimeout          = 5 * time.Second
)

// Reader reads and commits Kafka messages.
type Reader interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
}

// Repository inserts decoded click events.
type Repository interface {
	InsertBatch(ctx context.Context, evs []events.ClickEvent) error
}

// Metrics receives consumer counters.
type Metrics interface {
	AddConsumed(n int)
	ObserveBatchSize(size int)
	AddDedupSkipped()
	AddDedupError()
	AddPoison()
	AddInsertError()
}

// Dedup detects already processed click events.
type Dedup interface {
	Seen(ctx context.Context, eventID uuid.UUID) (bool, error)
	Mark(ctx context.Context, eventID uuid.UUID) error
}

// Options configures consumer batching, deduplication and shutdown.
type Options struct {
	BatchSize       int
	FlushInterval   time.Duration
	ShutdownTimeout time.Duration
	RetryAttempts   int
	RetryBaseDelay  time.Duration
	Dedup           Dedup
}

// Consumer reads batches of click events from Kafka.
type Consumer struct {
	reader  Reader
	repo    Repository
	opts    Options
	metrics Metrics
	logger  *slog.Logger

	lastFetch atomic.Int64
}

// New returns a Kafka click consumer.
func New(reader Reader, repo Repository, opts Options, metrics Metrics, logger *slog.Logger) *Consumer {
	if opts.BatchSize <= 0 {
		opts.BatchSize = defaultBatchSize
	}
	if opts.FlushInterval <= 0 {
		opts.FlushInterval = defaultFlushInterval
	}
	if opts.ShutdownTimeout <= 0 {
		opts.ShutdownTimeout = defaultShutdownTimeout
	}
	if opts.RetryAttempts <= 0 {
		opts.RetryAttempts = defaultRetryAttempts
	}
	if opts.RetryBaseDelay <= 0 {
		opts.RetryBaseDelay = defaultRetryBaseDelay
	}
	if logger == nil {
		logger = slog.Default()
	}
	if metrics == nil {
		metrics = nopMetrics{}
	}

	return &Consumer{
		reader:  reader,
		repo:    repo,
		opts:    opts,
		metrics: metrics,
		logger:  logger,
	}
}

// Run reads, batches and commits click events until ctx is canceled.
func (c *Consumer) Run(ctx context.Context) error {
	var batch []events.ClickEvent
	var pending []kafka.Message
	batchIDs := make(map[uuid.UUID]struct{}, c.opts.BatchSize)
	resetBatch := func() {
		batch = nil
		pending = nil
		clear(batchIDs)
	}

	for {
		fetchCtx, cancel := context.WithTimeout(ctx, c.opts.FlushInterval)
		msg, err := c.reader.FetchMessage(fetchCtx)
		cancel()

		if err != nil {
			if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				return c.shutdown(ctx, batch, pending)
			}
			if errors.Is(err, context.DeadlineExceeded) {
				c.lastFetch.Store(time.Now().UnixNano())
				if flushErr := c.flushWithFallback(ctx, batch, pending); flushErr != nil {
					return flushErr
				}
				resetBatch()
				continue
			}

			c.logger.ErrorContext(ctx, "consumer fetch failed", "error", err)
			if waitErr := wait(ctx, fetchBackoff); waitErr != nil {
				return c.shutdown(ctx, batch, pending)
			}
			continue
		}

		c.lastFetch.Store(time.Now().UnixNano())

		var event events.ClickEvent
		if err := json.Unmarshal(msg.Value, &event); err != nil {
			c.metrics.AddPoison()
			c.logger.WarnContext(ctx, "poison message",
				"offset", msg.Offset,
				"partition", msg.Partition,
				"error", err,
			)
			pending = append(pending, msg)
			if len(pending) >= c.opts.BatchSize {
				if flushErr := c.flushWithFallback(ctx, batch, pending); flushErr != nil {
					return flushErr
				}
				resetBatch()
			}
			continue
		}

		if event.SchemaVersion != events.SchemaVersion {
			c.logger.WarnContext(ctx, "poison message",
				"offset", msg.Offset,
				"partition", msg.Partition,
				"schema_version", event.SchemaVersion,
			)
			c.metrics.AddPoison()
			pending = append(pending, msg)
			if len(pending) >= c.opts.BatchSize {
				if flushErr := c.flushWithFallback(ctx, batch, pending); flushErr != nil {
					return flushErr
				}
				resetBatch()
			}
			continue
		}

		if c.opts.Dedup != nil {
			seen, err := c.opts.Dedup.Seen(ctx, event.EventID)
			if err != nil {
				c.logger.ErrorContext(ctx, "dedup seen failed", "error", err)
				c.metrics.AddDedupError()
				// Fail-open: do not let the local set reject this event.
			} else if seen {
				c.metrics.AddDedupSkipped()
				pending = append(pending, msg)
				if len(pending) >= c.opts.BatchSize {
					if flushErr := c.flushWithFallback(ctx, batch, pending); flushErr != nil {
						return flushErr
					}
					resetBatch()
				}
				continue
			} else if _, duplicate := batchIDs[event.EventID]; duplicate {
				c.metrics.AddDedupSkipped()
				pending = append(pending, msg)
				if len(pending) >= c.opts.BatchSize {
					if flushErr := c.flushWithFallback(ctx, batch, pending); flushErr != nil {
						return flushErr
					}
					resetBatch()
				}
				continue
			} else {
				batchIDs[event.EventID] = struct{}{}
			}
		}

		batch = append(batch, event)
		pending = append(pending, msg)

		if len(pending) >= c.opts.BatchSize {
			if flushErr := c.flushWithFallback(ctx, batch, pending); flushErr != nil {
				return flushErr
			}
			resetBatch()
		}
	}
}

// Healthy reports whether the consumer has polled Kafka within the health window.
func (c *Consumer) Healthy() bool {
	return c.HealthyAt(time.Now())
}

// HealthyAt reports whether the last successful poll was less than 30s before now.
func (c *Consumer) HealthyAt(now time.Time) bool {
	last := c.lastFetch.Load()
	if last == 0 {
		return false
	}
	return now.Sub(time.Unix(0, last)) < consumerHealthWindow
}

func (c *Consumer) shutdown(ctx context.Context, batch []events.ClickEvent, pending []kafka.Message) error {
	if len(pending) == 0 {
		return nil
	}
	return c.flushWithFallback(ctx, batch, pending)
}

func (c *Consumer) flushWithFallback(ctx context.Context, batch []events.ClickEvent, pending []kafka.Message) error {
	if ctx.Err() != nil {
		return c.flushDetached(ctx, batch, pending)
	}

	err := c.flush(ctx, batch, pending)
	if err == nil {
		return nil
	}
	if ctx.Err() == nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return c.flushDetached(ctx, batch, pending)
}

func (c *Consumer) flushDetached(ctx context.Context, batch []events.ClickEvent, pending []kafka.Message) error {
	timeout := c.opts.ShutdownTimeout
	if timeout <= 0 || timeout > shutdownFlushTimeout {
		timeout = shutdownFlushTimeout
	}
	flushCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	return c.flush(flushCtx, batch, pending)
}

func (c *Consumer) flush(ctx context.Context, batch []events.ClickEvent, pending []kafka.Message) error {
	if len(pending) == 0 {
		return nil
	}

	if len(batch) > 0 {
		if err := c.insertBatchWithRetry(ctx, batch); err != nil {
			return err
		}
		c.metrics.ObserveBatchSize(len(batch))

		if c.opts.Dedup != nil {
			for _, event := range batch {
				if err := c.opts.Dedup.Mark(ctx, event.EventID); err != nil {
					c.logger.ErrorContext(ctx, "dedup mark failed", "error", err)
					c.metrics.AddDedupError()
				}
			}
		}
	}

	commits := lastByPartition(pending)
	commitCtx, cancel := context.WithTimeout(ctx, commitTimeout)
	defer cancel()
	if err := c.reader.CommitMessages(commitCtx, commits...); err != nil {
		return fmt.Errorf("consumer: commit messages: %w", err)
	}

	c.metrics.AddConsumed(len(batch))
	return nil
}

func (c *Consumer) insertBatchWithRetry(ctx context.Context, batch []events.ClickEvent) error {
	var lastErr error

	for attempt := 0; attempt < c.opts.RetryAttempts; attempt++ {
		lastErr = c.repo.InsertBatch(ctx, batch)
		if lastErr == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt == c.opts.RetryAttempts-1 {
			break
		}
		if err := wait(ctx, c.retryDelay(attempt)); err != nil {
			return err
		}
	}

	c.metrics.AddInsertError()
	c.logger.ErrorContext(ctx, "clickhouse insert failed after retries",
		"attempts", c.opts.RetryAttempts,
		"rows", len(batch),
		"error", lastErr,
	)
	return fmt.Errorf("consumer: insert batch: %w", lastErr)
}

func (c *Consumer) retryDelay(attempt int) time.Duration {
	delay := c.opts.RetryBaseDelay << attempt
	if half := delay / 2; half > 0 {
		jitter, err := randomJitter(half)
		if err == nil {
			delay += jitter
		}
	}
	return delay
}

func randomJitter(limit time.Duration) (time.Duration, error) {
	n, err := rand.Int(rand.Reader, big.NewInt(int64(limit)+1))
	if err != nil {
		return 0, err
	}
	return time.Duration(n.Int64()), nil
}

func lastByPartition(msgs []kafka.Message) []kafka.Message {
	last := make(map[int]kafka.Message, len(msgs))
	for _, msg := range msgs {
		last[msg.Partition] = msg
	}

	partitions := make([]int, 0, len(last))
	for partition := range last {
		partitions = append(partitions, partition)
	}
	sort.Ints(partitions)

	commits := make([]kafka.Message, 0, len(partitions))
	for _, partition := range partitions {
		commits = append(commits, last[partition])
	}
	return commits
}

func wait(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type nopMetrics struct{}

func (nopMetrics) AddConsumed(int)      {}
func (nopMetrics) ObserveBatchSize(int) {}
func (nopMetrics) AddDedupSkipped()     {}
func (nopMetrics) AddDedupError()       {}
func (nopMetrics) AddPoison()           {}
func (nopMetrics) AddInsertError()      {}

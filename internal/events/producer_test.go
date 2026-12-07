package events

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
)

type fakeMetrics struct {
	mu       sync.Mutex
	produced int
	dropped  map[string]int
	errors   int
}

func newFakeMetrics() *fakeMetrics {
	return &fakeMetrics{dropped: make(map[string]int)}
}

func (m *fakeMetrics) IncProduced() {
	m.mu.Lock()
	m.produced++
	m.mu.Unlock()
}

func (m *fakeMetrics) AddDropped(reason string, count int) {
	m.mu.Lock()
	m.dropped[reason] += count
	m.mu.Unlock()
}

func (m *fakeMetrics) IncError() {
	m.mu.Lock()
	m.errors++
	m.mu.Unlock()
}

func (m *fakeMetrics) snapshot() (produced int, dropped map[string]int, errorsCount int) {
	m.mu.Lock()
	defer m.mu.Unlock()

	dropped = make(map[string]int, len(m.dropped))
	for reason, count := range m.dropped {
		dropped[reason] = count
	}
	return m.produced, dropped, m.errors
}

type fakeWriter struct {
	mu       sync.Mutex
	batches  [][]kafka.Message
	closed   bool
	writeErr error
	closeErr error
	block    <-chan struct{}
	started  chan struct{}
}

func newFakeWriter() *fakeWriter {
	return &fakeWriter{started: make(chan struct{}, 32)}
}

func (w *fakeWriter) WriteMessages(ctx context.Context, msgs ...kafka.Message) error {
	batch := make([]kafka.Message, len(msgs))
	copy(batch, msgs)

	w.mu.Lock()
	w.batches = append(w.batches, batch)
	block := w.block
	started := w.started
	writeErr := w.writeErr
	w.mu.Unlock()

	if started != nil {
		select {
		case started <- struct{}{}:
		default:
		}
	}
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return writeErr
}

func (w *fakeWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.closed = true
	return w.closeErr
}

func (w *fakeWriter) snapshot() (batches [][]kafka.Message, closed bool) {
	w.mu.Lock()
	defer w.mu.Unlock()

	batches = make([][]kafka.Message, len(w.batches))
	for i, batch := range w.batches {
		batches[i] = make([]kafka.Message, len(batch))
		copy(batches[i], batch)
	}
	return batches, w.closed
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
}

func testClickEvent(code string) ClickEvent {
	return ClickEvent{
		SchemaVersion: SchemaVersion,
		EventID:       uuid.New(),
		Code:          code,
		ClickedAt:     time.Now().UTC().Truncate(time.Millisecond),
	}
}

func TestNewProducerDefaults(t *testing.T) {
	producer := newProducer(ProducerConfig{}, newFakeWriter(), newFakeMetrics(), discardLogger())
	t.Cleanup(func() {
		_ = producer.Close(context.Background())
	})

	if got, want := cap(producer.buf), defaultBuffer; got != want {
		t.Fatalf("buffer capacity = %d, want %d", got, want)
	}
	if producer.batch != defaultBatch {
		t.Fatalf("batch = %d, want %d", producer.batch, defaultBatch)
	}
	if producer.flushInterval != defaultFlushInterval {
		t.Fatalf("flush interval = %v, want %v", producer.flushInterval, defaultFlushInterval)
	}
}

func TestProducerPublishCloseDrains(t *testing.T) {
	writer := newFakeWriter()
	metrics := newFakeMetrics()
	producer := newProducer(ProducerConfig{
		Buffer:        10,
		Batch:         2,
		FlushInterval: time.Hour,
	}, writer, metrics, discardLogger())

	codes := []string{"aaa111", "bbb222", "ccc333"}
	for _, code := range codes {
		if !producer.Publish(context.Background(), testClickEvent(code)) {
			t.Fatalf("Publish(%q) = false, want true", code)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := producer.Close(ctx); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	batches, closed := writer.snapshot()
	if !closed {
		t.Fatal("writer was not closed")
	}
	if len(batches) != 2 {
		t.Fatalf("WriteMessages calls = %d, want 2", len(batches))
	}

	var gotCodes []string
	for _, batch := range batches {
		for _, msg := range batch {
			var event ClickEvent
			if err := json.Unmarshal(msg.Value, &event); err != nil {
				t.Fatalf("decode message: %v", err)
			}
			gotCodes = append(gotCodes, string(msg.Key))
			if string(msg.Key) != event.Code {
				t.Fatalf("key = %q, event code = %q", msg.Key, event.Code)
			}
		}
	}
	if strings.Join(gotCodes, ",") != strings.Join(codes, ",") {
		t.Fatalf("codes = %v, want %v", gotCodes, codes)
	}

	produced, dropped, _ := metrics.snapshot()
	if produced != 3 {
		t.Fatalf("produced = %d, want 3", produced)
	}
	if len(dropped) != 0 {
		t.Fatalf("dropped = %v, want none", dropped)
	}
}

func TestProducerCloseDrainsHundred(t *testing.T) {
	writer := newFakeWriter()
	metrics := newFakeMetrics()
	producer := newProducer(ProducerConfig{
		Buffer:        100,
		Batch:         1000,
		FlushInterval: time.Hour,
	}, writer, metrics, discardLogger())

	for i := 0; i < 100; i++ {
		if !producer.Publish(context.Background(), testClickEvent(uuid.New().String())) {
			t.Fatalf("Publish(%d) = false", i)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := producer.Close(ctx); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	batches, closed := writer.snapshot()
	if !closed {
		t.Fatal("writer was not closed")
	}
	total := 0
	for _, batch := range batches {
		total += len(batch)
	}
	if total != 100 {
		t.Fatalf("messages written = %d, want 100", total)
	}

	produced, dropped, _ := metrics.snapshot()
	if produced != 100 {
		t.Fatalf("produced = %d, want 100", produced)
	}
	if len(dropped) != 0 {
		t.Fatalf("dropped = %v, want none", dropped)
	}
}

func TestProducerBatchBySize(t *testing.T) {
	writer := newFakeWriter()
	metrics := newFakeMetrics()
	producer := newProducer(ProducerConfig{
		Buffer:        10,
		Batch:         2,
		FlushInterval: time.Hour,
	}, writer, metrics, discardLogger())

	codes := []string{"one111", "two222", "three3", "four44"}
	for _, code := range codes {
		if !producer.Publish(context.Background(), testClickEvent(code)) {
			t.Fatalf("Publish(%q) = false", code)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := producer.Close(ctx); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	batches, _ := writer.snapshot()
	if len(batches) != 2 {
		t.Fatalf("WriteMessages calls = %d, want 2", len(batches))
	}
	for i, batch := range batches {
		if len(batch) != 2 {
			t.Fatalf("batch %d size = %d, want 2", i, len(batch))
		}
	}
}

func TestProducerBatchByInterval(t *testing.T) {
	writer := newFakeWriter()
	producer := newProducer(ProducerConfig{
		Buffer:        10,
		Batch:         100,
		FlushInterval: 10 * time.Millisecond,
	}, writer, newFakeMetrics(), discardLogger())

	if !producer.Publish(context.Background(), testClickEvent("timer1")) {
		t.Fatal("Publish() = false")
	}

	select {
	case <-writer.started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for interval flush")
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := producer.Close(ctx); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
}

func TestProducerBufferFull(t *testing.T) {
	block := make(chan struct{})
	writer := newFakeWriter()
	writer.block = block
	metrics := newFakeMetrics()
	producer := newProducer(ProducerConfig{
		Buffer:        1,
		Batch:         1,
		FlushInterval: time.Hour,
	}, writer, metrics, discardLogger())

	if !producer.Publish(context.Background(), testClickEvent("first1")) {
		t.Fatal("first Publish() = false")
	}
	select {
	case <-writer.started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for blocked write")
	}

	if !producer.Publish(context.Background(), testClickEvent("second")) {
		t.Fatal("second Publish() = false, want true")
	}
	if producer.Publish(context.Background(), testClickEvent("third1")) {
		t.Fatal("third Publish() = true, want false")
	}

	_, dropped, _ := metrics.snapshot()
	if dropped["buffer_full"] != 1 {
		t.Fatalf("dropped[buffer_full] = %d, want 1", dropped["buffer_full"])
	}

	close(block)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := producer.Close(ctx); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
}

func TestProducerWriteError(t *testing.T) {
	writer := newFakeWriter()
	writer.writeErr = errors.New("write failed")
	metrics := newFakeMetrics()
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	producer := newProducer(ProducerConfig{
		Buffer:        10,
		Batch:         2,
		FlushInterval: time.Hour,
	}, writer, metrics, logger)

	for _, code := range []string{"err111", "err222"} {
		if !producer.Publish(context.Background(), testClickEvent(code)) {
			t.Fatalf("Publish(%q) = false", code)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := producer.Close(ctx); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	_, dropped, errorsCount := metrics.snapshot()
	if errorsCount != 1 {
		t.Fatalf("errors = %d, want 1", errorsCount)
	}
	if dropped["write_error"] != 2 {
		t.Fatalf("dropped[write_error] = %d, want 2", dropped["write_error"])
	}
	if !strings.Contains(logBuf.String(), "kafka write failed") {
		t.Fatalf("log does not contain kafka write failed: %q", logBuf.String())
	}
}

func TestProducerCloseTimeout(t *testing.T) {
	block := make(chan struct{})
	writer := newFakeWriter()
	writer.block = block
	metrics := newFakeMetrics()
	producer := newProducer(ProducerConfig{
		Buffer:        10,
		Batch:         1,
		FlushInterval: time.Hour,
	}, writer, metrics, discardLogger())

	if !producer.Publish(context.Background(), testClickEvent("close1")) {
		t.Fatal("Publish() = false")
	}
	select {
	case <-writer.started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for blocked write")
	}

	shortCtx, shortCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer shortCancel()
	if err := producer.Close(shortCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first Close() error = %v, want deadline exceeded", err)
	}

	_, dropped, errorsCount := metrics.snapshot()
	if dropped["shutdown"] != 1 {
		t.Fatalf("dropped[shutdown] = %d, want 1", dropped["shutdown"])
	}
	if errorsCount != 0 {
		t.Fatalf("errors = %d, want 0", errorsCount)
	}

	close(block)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := producer.Close(ctx); err != nil {
		t.Fatalf("second Close() error = %v", err)
	}

	_, dropped, errorsCount = metrics.snapshot()
	if dropped["shutdown"] != 1 {
		t.Fatalf("dropped[shutdown] after second Close = %d, want 1", dropped["shutdown"])
	}
	if dropped["write_error"] != 0 {
		t.Fatalf("dropped[write_error] = %d, want 0", dropped["write_error"])
	}
	if errorsCount != 0 {
		t.Fatalf("errors after second Close = %d, want 0", errorsCount)
	}

	_, closed := writer.snapshot()
	if !closed {
		t.Fatal("writer was not closed")
	}
}

func TestProducerCloseTimeoutQueued(t *testing.T) {
	block := make(chan struct{})
	writer := newFakeWriter()
	writer.block = block
	metrics := newFakeMetrics()
	producer := newProducer(ProducerConfig{
		Buffer:        10,
		Batch:         1,
		FlushInterval: time.Hour,
	}, writer, metrics, discardLogger())

	for _, code := range []string{"queue1", "queue2", "queue3"} {
		if !producer.Publish(context.Background(), testClickEvent(code)) {
			t.Fatalf("Publish(%q) = false", code)
		}
	}
	select {
	case <-writer.started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for blocked write")
	}

	shortCtx, shortCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer shortCancel()
	if err := producer.Close(shortCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first Close() error = %v, want deadline exceeded", err)
	}

	produced, dropped, errorsCount := metrics.snapshot()
	if produced != 3 {
		t.Fatalf("produced = %d, want 3", produced)
	}
	if dropped["shutdown"] != 3 {
		t.Fatalf("dropped[shutdown] = %d, want 3", dropped["shutdown"])
	}
	if errorsCount != 0 {
		t.Fatalf("errors = %d, want 0", errorsCount)
	}

	close(block)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := producer.Close(ctx); err != nil {
		t.Fatalf("second Close() error = %v", err)
	}

	produced, dropped, errorsCount = metrics.snapshot()
	if produced != 3 {
		t.Fatalf("produced after second Close = %d, want 3", produced)
	}
	if dropped["shutdown"] != 3 {
		t.Fatalf("dropped[shutdown] after second Close = %d, want 3", dropped["shutdown"])
	}
	if dropped["write_error"] != 0 {
		t.Fatalf("dropped[write_error] = %d, want 0", dropped["write_error"])
	}
	if errorsCount != 0 {
		t.Fatalf("errors after second Close = %d, want 0", errorsCount)
	}

	_, closed := writer.snapshot()
	if !closed {
		t.Fatal("writer was not closed")
	}
}

func TestProducerPublishAfterClose(t *testing.T) {
	writer := newFakeWriter()
	metrics := newFakeMetrics()
	producer := newProducer(ProducerConfig{
		Buffer:        10,
		Batch:         100,
		FlushInterval: time.Hour,
	}, writer, metrics, discardLogger())

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := producer.Close(ctx); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	if producer.Publish(context.Background(), testClickEvent("late11")) {
		t.Fatal("Publish() after Close = true, want false")
	}

	_, dropped, _ := metrics.snapshot()
	if dropped["shutdown"] != 1 {
		t.Fatalf("dropped[shutdown] = %d, want 1", dropped["shutdown"])
	}
}

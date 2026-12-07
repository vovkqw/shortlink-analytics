package consumer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"github.com/vovkqw/shortlink-analytics/internal/events"
)

type fetchStep struct {
	msg kafka.Message
	err error
}

type fakeReader struct {
	mu        sync.Mutex
	steps     []fetchStep
	next      int
	commits   [][]kafka.Message
	commitErr error
	fetched   chan struct{}
	onCommit  func()
}

func newFakeReader(steps ...fetchStep) *fakeReader {
	return &fakeReader{
		steps:   steps,
		fetched: make(chan struct{}, 32),
	}
}

func (r *fakeReader) FetchMessage(ctx context.Context) (kafka.Message, error) {
	r.mu.Lock()
	if r.next >= len(r.steps) {
		r.mu.Unlock()
		<-ctx.Done()
		return kafka.Message{}, ctx.Err()
	}
	step := r.steps[r.next]
	r.next++
	r.mu.Unlock()

	select {
	case r.fetched <- struct{}{}:
	default:
	}
	return step.msg, step.err
}

func (r *fakeReader) CommitMessages(_ context.Context, msgs ...kafka.Message) error {
	r.mu.Lock()
	batch := make([]kafka.Message, len(msgs))
	copy(batch, msgs)
	r.commits = append(r.commits, batch)
	err := r.commitErr
	onCommit := r.onCommit
	r.mu.Unlock()

	if onCommit != nil {
		onCommit()
	}
	return err
}

func (r *fakeReader) commitSnapshot() [][]kafka.Message {
	r.mu.Lock()
	defer r.mu.Unlock()

	commits := make([][]kafka.Message, len(r.commits))
	for i, batch := range r.commits {
		commits[i] = make([]kafka.Message, len(batch))
		copy(commits[i], batch)
	}
	return commits
}

type fakeRepo struct {
	mu                sync.Mutex
	batches           [][]events.ClickEvent
	err               error
	failRemaining     int
	attempts          int
	onInsert          func()
	ctxErrAfterInsert bool
}

func (r *fakeRepo) InsertBatch(ctx context.Context, evs []events.ClickEvent) error {
	r.mu.Lock()
	r.attempts++
	batch := make([]events.ClickEvent, len(evs))
	copy(batch, evs)
	r.batches = append(r.batches, batch)

	var err error
	if r.failRemaining > 0 {
		r.failRemaining--
		err = r.err
	}
	onInsert := r.onInsert
	r.mu.Unlock()

	if onInsert != nil {
		onInsert()
	}
	if r.ctxErrAfterInsert {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
	}
	return err
}

func (r *fakeRepo) attemptCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.attempts
}

func (r *fakeRepo) snapshot() [][]events.ClickEvent {
	r.mu.Lock()
	defer r.mu.Unlock()

	batches := make([][]events.ClickEvent, len(r.batches))
	for i, batch := range r.batches {
		batches[i] = make([]events.ClickEvent, len(batch))
		copy(batches[i], batch)
	}
	return batches
}

type fakeMetrics struct {
	mu           sync.Mutex
	consumed     int
	observed     []int
	dedupSkipped int
	dedupErrors  int
	poison       int
	insertErrors int
}

func (m *fakeMetrics) AddConsumed(n int) {
	m.mu.Lock()
	m.consumed += n
	m.mu.Unlock()
}

func (m *fakeMetrics) ObserveBatchSize(size int) {
	m.mu.Lock()
	m.observed = append(m.observed, size)
	m.mu.Unlock()
}

func (m *fakeMetrics) AddDedupSkipped() {
	m.mu.Lock()
	m.dedupSkipped++
	m.mu.Unlock()
}

func (m *fakeMetrics) AddDedupError() {
	m.mu.Lock()
	m.dedupErrors++
	m.mu.Unlock()
}

func (m *fakeMetrics) AddPoison() {
	m.mu.Lock()
	m.poison++
	m.mu.Unlock()
}

func (m *fakeMetrics) AddInsertError() {
	m.mu.Lock()
	m.insertErrors++
	m.mu.Unlock()
}

func (m *fakeMetrics) errorSnapshot() (poison, insertErrors int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.poison, m.insertErrors
}

func (m *fakeMetrics) snapshot() (int, []int) {
	m.mu.Lock()
	defer m.mu.Unlock()

	observed := make([]int, len(m.observed))
	copy(observed, m.observed)
	return m.consumed, observed
}

func (m *fakeMetrics) dedupSnapshot() (skipped, errorsCount int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.dedupSkipped, m.dedupErrors
}

type fakeDedup struct {
	seen      map[uuid.UUID]bool
	seenErr   error
	markErr   error
	marked    []uuid.UUID
	seenCalls int
	markCalls int
	onMark    func()
}

func (d *fakeDedup) Seen(_ context.Context, eventID uuid.UUID) (bool, error) {
	d.seenCalls++
	if d.seenErr != nil {
		return false, d.seenErr
	}
	return d.seen[eventID], nil
}

func (d *fakeDedup) Mark(_ context.Context, eventID uuid.UUID) error {
	d.markCalls++
	if d.markErr != nil {
		return d.markErr
	}
	d.marked = append(d.marked, eventID)
	if d.onMark != nil {
		d.onMark()
	}
	return nil
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
}

type notifyBuffer struct {
	mu    sync.Mutex
	buf   bytes.Buffer
	once  sync.Once
	wrote chan struct{}
}

func newNotifyBuffer() *notifyBuffer {
	return &notifyBuffer{wrote: make(chan struct{})}
}

func (b *notifyBuffer) Write(p []byte) (int, error) {
	b.once.Do(func() {
		close(b.wrote)
	})
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *notifyBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func testMessage(code string, partition int, offset int64) kafka.Message {
	return testMessageWithID(code, partition, offset, uuid.New())
}

func testMessageWithID(code string, partition int, offset int64, eventID uuid.UUID) kafka.Message {
	return testMessageWithSchema(code, partition, offset, events.SchemaVersion, eventID)
}

func testMessageWithSchema(code string, partition int, offset int64, schemaVersion int, eventID uuid.UUID) kafka.Message {
	event := events.ClickEvent{
		SchemaVersion: schemaVersion,
		EventID:       eventID,
		Code:          code,
		ClickedAt:     time.Now().UTC().Truncate(time.Millisecond),
	}
	value, err := json.Marshal(event)
	if err != nil {
		panic(err)
	}
	return kafka.Message{
		Partition: partition,
		Offset:    offset,
		Key:       []byte(code),
		Value:     value,
	}
}

func TestRunBatchBySize(t *testing.T) {
	reader := newFakeReader(
		fetchStep{msg: testMessage("one", 0, 1)},
		fetchStep{msg: testMessage("two", 0, 2)},
		fetchStep{msg: testMessage("three", 0, 3)},
		fetchStep{err: context.Canceled},
	)
	repo := &fakeRepo{}
	metrics := &fakeMetrics{}
	consumer := New(reader, repo, Options{BatchSize: 2, FlushInterval: time.Hour}, metrics, discardLogger())

	if err := consumer.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	batches := repo.snapshot()
	if len(batches) != 2 {
		t.Fatalf("insert batches = %d, want 2", len(batches))
	}
	if len(batches[0]) != 2 || len(batches[1]) != 1 {
		t.Fatalf("batch sizes = [%d %d], want [2 1]", len(batches[0]), len(batches[1]))
	}

	commits := reader.commitSnapshot()
	if len(commits) != 2 {
		t.Fatalf("commit calls = %d, want 2", len(commits))
	}
	if commits[0][0].Offset != 2 || commits[1][0].Offset != 3 {
		t.Fatalf("committed offsets = %d/%d, want 2/3", commits[0][0].Offset, commits[1][0].Offset)
	}

	consumed, observed := metrics.snapshot()
	if consumed != 3 {
		t.Fatalf("consumed = %d, want 3", consumed)
	}
	if len(observed) != 2 || observed[0] != 2 || observed[1] != 1 {
		t.Fatalf("observed batch sizes = %v, want [2 1]", observed)
	}
}

func TestRunFlushByInterval(t *testing.T) {
	reader := newFakeReader(
		fetchStep{msg: testMessage("one", 0, 1)},
		fetchStep{err: context.DeadlineExceeded},
		fetchStep{err: context.Canceled},
	)
	repo := &fakeRepo{}
	metrics := &fakeMetrics{}
	consumer := New(reader, repo, Options{BatchSize: 100, FlushInterval: 20 * time.Millisecond}, metrics, discardLogger())

	if err := consumer.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	batches := repo.snapshot()
	if len(batches) != 1 || len(batches[0]) != 1 {
		t.Fatalf("insert batches = %v, want one event", batches)
	}
	commits := reader.commitSnapshot()
	if len(commits) != 1 || len(commits[0]) != 1 {
		t.Fatalf("commit calls = %v, want one message", commits)
	}
	consumed, _ := metrics.snapshot()
	if consumed != 1 {
		t.Fatalf("consumed = %d, want 1", consumed)
	}
}

func TestRunPoisonMessage(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	poison := kafka.Message{Partition: 0, Offset: 10, Value: []byte("{not-json")}
	reader := newFakeReader(
		fetchStep{msg: poison},
		fetchStep{msg: testMessage("valid", 1, 11)},
		fetchStep{err: context.Canceled},
	)
	repo := &fakeRepo{}
	metrics := &fakeMetrics{}
	consumer := New(reader, repo, Options{BatchSize: 2, FlushInterval: time.Hour}, metrics, logger)

	if err := consumer.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	batches := repo.snapshot()
	if len(batches) != 1 || len(batches[0]) != 1 || batches[0][0].Code != "valid" {
		t.Fatalf("inserted batches = %v, want only valid event", batches)
	}

	commits := reader.commitSnapshot()
	if len(commits) != 1 || len(commits[0]) != 2 {
		t.Fatalf("commit calls = %v, want both pending messages", commits)
	}
	consumed, _ := metrics.snapshot()
	if consumed != 1 {
		t.Fatalf("consumed = %d, want 1", consumed)
	}
	poisonCount, insertErrors := metrics.errorSnapshot()
	if poisonCount != 1 || insertErrors != 0 {
		t.Fatalf("poison/insert errors = %d/%d, want 1/0", poisonCount, insertErrors)
	}
	if !bytes.Contains(logs.Bytes(), []byte("poison message")) {
		t.Fatalf("log does not contain poison message: %q", logs.String())
	}
	if bytes.Contains(logs.Bytes(), poison.Value) {
		t.Fatalf("log contains poison value: %q", logs.String())
	}
}

func TestRunPoisonSchemaVersion(t *testing.T) {
	tests := []struct {
		name    string
		version int
	}{
		{name: "zero", version: 0},
		{name: "two", version: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var logs bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&logs, nil))
			msg := testMessageWithSchema("bad-schema", 0, 1, tt.version, uuid.New())
			dedup := &fakeDedup{}
			reader := newFakeReader(
				fetchStep{msg: msg},
				fetchStep{err: context.Canceled},
			)
			repo := &fakeRepo{}
			metrics := &fakeMetrics{}
			consumer := New(reader, repo, Options{
				BatchSize:     1,
				FlushInterval: time.Hour,
				Dedup:         dedup,
			}, metrics, logger)

			if err := consumer.Run(context.Background()); err != nil {
				t.Fatalf("Run() error = %v", err)
			}

			if batches := repo.snapshot(); len(batches) != 0 {
				t.Fatalf("insert calls = %d, want 0", len(batches))
			}
			if commits := reader.commitSnapshot(); len(commits) != 1 {
				t.Fatalf("commit calls = %d, want 1", len(commits))
			}
			consumed, _ := metrics.snapshot()
			if consumed != 0 {
				t.Fatalf("consumed = %d, want 0", consumed)
			}
			poisonCount, insertErrors := metrics.errorSnapshot()
			if poisonCount != 1 || insertErrors != 0 {
				t.Fatalf("poison/insert errors = %d/%d, want 1/0", poisonCount, insertErrors)
			}
			if dedup.seenCalls != 0 {
				t.Fatalf("dedup Seen calls = %d, want 0", dedup.seenCalls)
			}
			if !bytes.Contains(logs.Bytes(), []byte("poison message")) {
				t.Fatalf("log does not contain poison message: %q", logs.String())
			}
			if !bytes.Contains(logs.Bytes(), []byte("schema_version")) {
				t.Fatalf("log does not contain schema_version: %q", logs.String())
			}
			if bytes.Contains(logs.Bytes(), msg.Value) {
				t.Fatalf("log contains poison value: %q", logs.String())
			}
		})
	}
}

func TestRunPoisonSchemaVersionWithValid(t *testing.T) {
	invalid := testMessageWithSchema("bad-schema", 0, 1, 2, uuid.New())
	valid := testMessageWithSchema("valid", 1, 2, events.SchemaVersion, uuid.New())
	reader := newFakeReader(
		fetchStep{msg: invalid},
		fetchStep{msg: valid},
		fetchStep{err: context.Canceled},
	)
	repo := &fakeRepo{}
	metrics := &fakeMetrics{}
	consumer := New(reader, repo, Options{BatchSize: 2, FlushInterval: time.Hour}, metrics, discardLogger())

	if err := consumer.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	batches := repo.snapshot()
	if len(batches) != 1 || len(batches[0]) != 1 || batches[0][0].SchemaVersion != events.SchemaVersion {
		t.Fatalf("inserted batches = %v, want only valid version", batches)
	}
	commits := reader.commitSnapshot()
	if len(commits) != 1 || len(commits[0]) != 2 {
		t.Fatalf("commit calls = %v, want both pending messages", commits)
	}
	consumed, _ := metrics.snapshot()
	if consumed != 1 {
		t.Fatalf("consumed = %d, want 1", consumed)
	}
	poisonCount, insertErrors := metrics.errorSnapshot()
	if poisonCount != 1 || insertErrors != 0 {
		t.Fatalf("poison/insert errors = %d/%d, want 1/0", poisonCount, insertErrors)
	}
}

func TestRunInsertError(t *testing.T) {
	insertErr := errors.New("insert failed")
	reader := newFakeReader(fetchStep{msg: testMessage("one", 0, 1)})
	repo := &fakeRepo{err: insertErr, failRemaining: 1}
	metrics := &fakeMetrics{}
	consumer := New(reader, repo, Options{
		BatchSize:      1,
		FlushInterval:  time.Hour,
		RetryAttempts:  1,
		RetryBaseDelay: time.Millisecond,
	}, metrics, discardLogger())

	err := consumer.Run(context.Background())
	if !errors.Is(err, insertErr) {
		t.Fatalf("Run() error = %v, want insert error", err)
	}
	if repo.attemptCount() != 1 {
		t.Fatalf("insert attempts = %d, want 1", repo.attemptCount())
	}
	if commits := reader.commitSnapshot(); len(commits) != 0 {
		t.Fatalf("commit calls = %d, want 0", len(commits))
	}
	consumed, _ := metrics.snapshot()
	if consumed != 0 {
		t.Fatalf("consumed = %d, want 0", consumed)
	}
	_, insertErrors := metrics.errorSnapshot()
	if insertErrors != 1 {
		t.Fatalf("insert errors = %d, want 1", insertErrors)
	}
}

func TestRunRetrySucceedsAfterTwoFailures(t *testing.T) {
	insertErr := errors.New("insert failed")
	reader := newFakeReader(
		fetchStep{msg: testMessage("retry", 0, 1)},
		fetchStep{err: context.Canceled},
	)
	repo := &fakeRepo{err: insertErr, failRemaining: 2}
	metrics := &fakeMetrics{}
	consumer := New(reader, repo, Options{
		BatchSize:      1,
		FlushInterval:  time.Hour,
		RetryAttempts:  5,
		RetryBaseDelay: time.Millisecond,
	}, metrics, discardLogger())

	if err := consumer.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if got := repo.attemptCount(); got != 3 {
		t.Fatalf("insert attempts = %d, want 3", got)
	}
	consumed, _ := metrics.snapshot()
	if consumed != 1 {
		t.Fatalf("consumed = %d, want 1", consumed)
	}
	_, insertErrors := metrics.errorSnapshot()
	if insertErrors != 0 {
		t.Fatalf("insert errors = %d, want 0", insertErrors)
	}
	if commits := reader.commitSnapshot(); len(commits) != 1 {
		t.Fatalf("commit calls = %d, want 1", len(commits))
	}
}

func TestRunInsertRetryExhausted(t *testing.T) {
	insertErr := errors.New("insert failed")
	reader := newFakeReader(fetchStep{msg: testMessage("fail", 0, 1)})
	repo := &fakeRepo{err: insertErr, failRemaining: 10}
	metrics := &fakeMetrics{}
	consumer := New(reader, repo, Options{
		BatchSize:      1,
		FlushInterval:  time.Hour,
		RetryAttempts:  3,
		RetryBaseDelay: time.Millisecond,
	}, metrics, discardLogger())

	err := consumer.Run(context.Background())
	if !errors.Is(err, insertErr) {
		t.Fatalf("Run() error = %v, want insert error", err)
	}
	if got := repo.attemptCount(); got != 3 {
		t.Fatalf("insert attempts = %d, want 3", got)
	}
	if commits := reader.commitSnapshot(); len(commits) != 0 {
		t.Fatalf("commit calls = %d, want 0", len(commits))
	}
	consumed, _ := metrics.snapshot()
	if consumed != 0 {
		t.Fatalf("consumed = %d, want 0", consumed)
	}
	_, insertErrors := metrics.errorSnapshot()
	if insertErrors != 1 {
		t.Fatalf("insert errors = %d, want 1", insertErrors)
	}
}

func TestRunPoisonMetric(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	poison := kafka.Message{Partition: 0, Offset: 10, Value: []byte("{not-json")}
	reader := newFakeReader(
		fetchStep{msg: poison},
		fetchStep{msg: testMessage("valid", 1, 11)},
		fetchStep{err: context.Canceled},
	)
	repo := &fakeRepo{}
	metrics := &fakeMetrics{}
	consumer := New(reader, repo, Options{BatchSize: 2, FlushInterval: time.Hour}, metrics, logger)

	if err := consumer.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	poisonCount, insertErrors := metrics.errorSnapshot()
	if poisonCount != 1 || insertErrors != 0 {
		t.Fatalf("poison/insert errors = %d/%d, want 1/0", poisonCount, insertErrors)
	}
	consumed, _ := metrics.snapshot()
	if consumed != 1 {
		t.Fatalf("consumed = %d, want 1", consumed)
	}
	if commits := reader.commitSnapshot(); len(commits) != 1 {
		t.Fatalf("commit calls = %d, want 1", len(commits))
	}
	if !bytes.Contains(logs.Bytes(), []byte("poison message")) {
		t.Fatalf("log does not contain poison message: %q", logs.String())
	}
	if bytes.Contains(logs.Bytes(), poison.Value) {
		t.Fatalf("log contains poison value: %q", logs.String())
	}
}

func TestRunPoisonThenInsertFailureNoCommit(t *testing.T) {
	insertErr := errors.New("insert failed")
	poison := kafka.Message{Partition: 0, Offset: 10, Value: []byte("{not-json")}
	reader := newFakeReader(
		fetchStep{msg: poison},
		fetchStep{msg: testMessage("valid", 1, 11)},
	)
	repo := &fakeRepo{err: insertErr, failRemaining: 10}
	metrics := &fakeMetrics{}
	consumer := New(reader, repo, Options{
		BatchSize:      2,
		FlushInterval:  time.Hour,
		RetryAttempts:  1,
		RetryBaseDelay: time.Millisecond,
	}, metrics, discardLogger())

	err := consumer.Run(context.Background())
	if !errors.Is(err, insertErr) {
		t.Fatalf("Run() error = %v, want insert error", err)
	}
	if commits := reader.commitSnapshot(); len(commits) != 0 {
		t.Fatalf("commit calls = %d, want 0", len(commits))
	}
	poisonCount, insertErrors := metrics.errorSnapshot()
	if poisonCount != 1 || insertErrors != 1 {
		t.Fatalf("poison/insert errors = %d/%d, want 1/1", poisonCount, insertErrors)
	}
	consumed, _ := metrics.snapshot()
	if consumed != 0 {
		t.Fatalf("consumed = %d, want 0", consumed)
	}
}

func TestRunGracefulShutdown(t *testing.T) {
	reader := newFakeReader(fetchStep{msg: testMessage("one", 0, 1)})
	repo := &fakeRepo{}
	metrics := &fakeMetrics{}
	consumer := New(reader, repo, Options{BatchSize: 100, FlushInterval: time.Hour}, metrics, discardLogger())

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- consumer.Run(ctx)
	}()

	select {
	case <-reader.fetched:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first fetch")
	}
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for shutdown")
	}

	batches := repo.snapshot()
	if len(batches) != 1 || len(batches[0]) != 1 {
		t.Fatalf("insert batches = %v, want one event", batches)
	}
	if commits := reader.commitSnapshot(); len(commits) != 1 {
		t.Fatalf("commit calls = %d, want 1", len(commits))
	}
	consumed, _ := metrics.snapshot()
	if consumed != 1 {
		t.Fatalf("consumed = %d, want 1", consumed)
	}
}

func TestRunGracefulShutdownDrainsHundred(t *testing.T) {
	steps := make([]fetchStep, 0, 101)
	for i := 0; i < 100; i++ {
		steps = append(steps, fetchStep{
			msg: testMessage(uuid.New().String(), 0, int64(i+1)),
		})
	}
	steps = append(steps, fetchStep{err: context.Canceled})
	reader := newFakeReader(steps...)
	repo := &fakeRepo{}
	metrics := &fakeMetrics{}
	consumer := New(reader, repo, Options{
		BatchSize:     1000,
		FlushInterval: time.Hour,
	}, metrics, discardLogger())

	if err := consumer.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	batches := repo.snapshot()
	if len(batches) != 1 || len(batches[0]) != 100 {
		t.Fatalf("insert batches = %v, want one batch of 100", batches)
	}
	if commits := reader.commitSnapshot(); len(commits) != 1 {
		t.Fatalf("commit calls = %d, want 1", len(commits))
	}
	consumed, _ := metrics.snapshot()
	if consumed != 100 {
		t.Fatalf("consumed = %d, want 100", consumed)
	}
}

func TestRunCancellationDuringFlushStillCommits(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	repo := &fakeRepo{
		onInsert: func() {
			once.Do(func() {
				close(started)
			})
			<-release
		},
		ctxErrAfterInsert: true,
	}
	reader := newFakeReader(
		fetchStep{msg: testMessage("cancel-flush", 0, 1)},
	)
	metrics := &fakeMetrics{}
	consumer := New(reader, repo, Options{
		BatchSize:       1,
		FlushInterval:   time.Hour,
		ShutdownTimeout: time.Second,
	}, metrics, discardLogger())

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- consumer.Run(ctx)
	}()

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for insert")
	}
	cancel()
	close(release)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for Run to finish")
	}

	if repo.attemptCount() < 2 {
		t.Fatalf("insert attempts = %d, want at least 2", repo.attemptCount())
	}
	if commits := reader.commitSnapshot(); len(commits) != 1 {
		t.Fatalf("commit calls = %d, want 1", len(commits))
	}
	consumed, _ := metrics.snapshot()
	if consumed != 1 {
		t.Fatalf("consumed = %d, want 1", consumed)
	}
}

func TestRunCommitsLastOffsetPerPartition(t *testing.T) {
	reader := newFakeReader(
		fetchStep{msg: testMessage("partition0a", 0, 1)},
		fetchStep{msg: testMessage("partition0b", 0, 2)},
		fetchStep{msg: testMessage("partition1a", 1, 5)},
		fetchStep{err: context.Canceled},
	)
	repo := &fakeRepo{}
	metrics := &fakeMetrics{}
	consumer := New(reader, repo, Options{BatchSize: 3, FlushInterval: time.Hour}, metrics, discardLogger())

	if err := consumer.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	commits := reader.commitSnapshot()
	if len(commits) != 1 {
		t.Fatalf("commit calls = %d, want 1", len(commits))
	}
	if len(commits[0]) != 2 {
		t.Fatalf("committed messages = %d, want 2", len(commits[0]))
	}

	last := make(map[int]int64)
	for _, msg := range commits[0] {
		last[msg.Partition] = msg.Offset
	}
	if last[0] != 2 || last[1] != 5 {
		t.Fatalf("last offsets = %v, want partition 0:2, partition 1:5", last)
	}
}

func TestRunEmptyBatch(t *testing.T) {
	reader := newFakeReader(
		fetchStep{err: context.DeadlineExceeded},
		fetchStep{err: context.Canceled},
	)
	repo := &fakeRepo{}
	metrics := &fakeMetrics{}
	consumer := New(reader, repo, Options{BatchSize: 10, FlushInterval: 20 * time.Millisecond}, metrics, discardLogger())

	if err := consumer.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if batches := repo.snapshot(); len(batches) != 0 {
		t.Fatalf("insert calls = %d, want 0", len(batches))
	}
	if commits := reader.commitSnapshot(); len(commits) != 0 {
		t.Fatalf("commit calls = %d, want 0", len(commits))
	}
	consumed, _ := metrics.snapshot()
	if consumed != 0 {
		t.Fatalf("consumed = %d, want 0", consumed)
	}
}

func TestConsumerHealthState(t *testing.T) {
	consumer := New(
		newFakeReader(),
		&fakeRepo{},
		Options{},
		&fakeMetrics{},
		discardLogger(),
	)
	now := time.Now()

	if consumer.HealthyAt(now) {
		t.Fatal("initial HealthyAt() = true, want false")
	}
	consumer.lastFetch.Store(now.Add(-10 * time.Second).UnixNano())
	if !consumer.HealthyAt(now) {
		t.Fatal("HealthyAt() = false for a recent poll")
	}
	consumer.lastFetch.Store(now.Add(-31 * time.Second).UnixNano())
	if consumer.HealthyAt(now) {
		t.Fatal("HealthyAt() = true for a stale poll")
	}
}

func TestConsumerHealthOnDeadline(t *testing.T) {
	reader := newFakeReader(
		fetchStep{err: context.DeadlineExceeded},
		fetchStep{err: context.Canceled},
	)
	consumer := New(reader, &fakeRepo{}, Options{FlushInterval: time.Hour}, &fakeMetrics{}, discardLogger())

	if err := consumer.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if !consumer.HealthyAt(time.Now()) {
		t.Fatal("HealthyAt() = false after DeadlineExceeded, want true")
	}
}

func TestConsumerHealthNotUpdatedOnCancel(t *testing.T) {
	reader := newFakeReader(fetchStep{err: context.Canceled})
	consumer := New(reader, &fakeRepo{}, Options{FlushInterval: time.Hour}, &fakeMetrics{}, discardLogger())

	if err := consumer.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if consumer.HealthyAt(time.Now()) {
		t.Fatal("HealthyAt() = true after context.Canceled, want false")
	}
}

func TestRunFetchErrorBackoff(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	reader := newFakeReader(
		fetchStep{err: errors.New("broker unavailable")},
		fetchStep{msg: testMessage("after-error", 0, 1)},
		fetchStep{err: context.Canceled},
	)
	repo := &fakeRepo{}
	metrics := &fakeMetrics{}
	consumer := New(reader, repo, Options{BatchSize: 1, FlushInterval: time.Hour}, metrics, logger)

	if err := consumer.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if !bytes.Contains(logs.Bytes(), []byte("consumer fetch failed")) {
		t.Fatalf("log does not contain consumer fetch failed: %q", logs.String())
	}

	batches := repo.snapshot()
	if len(batches) != 1 || len(batches[0]) != 1 || batches[0][0].Code != "after-error" {
		t.Fatalf("inserted batches = %v, want one after-error event", batches)
	}
	commits := reader.commitSnapshot()
	if len(commits) != 1 || len(commits[0]) != 1 {
		t.Fatalf("commit calls = %v, want one message", commits)
	}
	consumed, _ := metrics.snapshot()
	if consumed != 1 {
		t.Fatalf("consumed = %d, want 1", consumed)
	}
}

func TestRunFetchErrorCancelDuringBackoff(t *testing.T) {
	logs := newNotifyBuffer()
	logger := slog.New(slog.NewTextHandler(logs, nil))
	reader := newFakeReader(fetchStep{err: errors.New("broker unavailable")})
	repo := &fakeRepo{}
	metrics := &fakeMetrics{}
	consumer := New(reader, repo, Options{BatchSize: 1, FlushInterval: time.Hour}, metrics, logger)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- consumer.Run(ctx)
	}()

	select {
	case <-reader.fetched:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for fetch error")
	}
	select {
	case <-logs.wrote:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for fetch error log")
	}

	time.AfterFunc(20*time.Millisecond, cancel)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run() error = %v, want nil (empty shutdown flush)", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for Run to stop")
	}

	if !bytes.Contains([]byte(logs.String()), []byte("consumer fetch failed")) {
		t.Fatalf("log does not contain consumer fetch failed: %q", logs.String())
	}
	if batches := repo.snapshot(); len(batches) != 0 {
		t.Fatalf("insert calls = %d, want 0", len(batches))
	}
	if commits := reader.commitSnapshot(); len(commits) != 0 {
		t.Fatalf("commit calls = %d, want 0", len(commits))
	}
}

func TestRunCommitError(t *testing.T) {
	commitErr := errors.New("commit failed")
	reader := newFakeReader(
		fetchStep{msg: testMessage("one", 0, 1)},
		fetchStep{err: context.Canceled},
	)
	reader.commitErr = commitErr
	repo := &fakeRepo{}
	metrics := &fakeMetrics{}
	consumer := New(reader, repo, Options{BatchSize: 1, FlushInterval: time.Hour}, metrics, discardLogger())

	err := consumer.Run(context.Background())
	if !errors.Is(err, commitErr) {
		t.Fatalf("Run() error = %v, want commit error", err)
	}

	batches := repo.snapshot()
	if len(batches) != 1 || len(batches[0]) != 1 {
		t.Fatalf("insert calls = %v, want one event", batches)
	}
	if commits := reader.commitSnapshot(); len(commits) != 1 {
		t.Fatalf("commit attempts = %d, want 1", len(commits))
	}
	consumed, _ := metrics.snapshot()
	if consumed != 0 {
		t.Fatalf("consumed = %d, want 0", consumed)
	}
}

func TestRunDedupSkipsDuplicate(t *testing.T) {
	firstID := uuid.New()
	duplicateID := uuid.New()
	dedup := &fakeDedup{seen: map[uuid.UUID]bool{duplicateID: true}}
	reader := newFakeReader(
		fetchStep{msg: testMessageWithID("first", 0, 1, firstID)},
		fetchStep{msg: testMessageWithID("duplicate", 1, 2, duplicateID)},
		fetchStep{err: context.Canceled},
	)
	repo := &fakeRepo{}
	metrics := &fakeMetrics{}
	consumer := New(reader, repo, Options{
		BatchSize:     2,
		FlushInterval: time.Hour,
		Dedup:         dedup,
	}, metrics, discardLogger())

	if err := consumer.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	batches := repo.snapshot()
	if len(batches) != 1 || len(batches[0]) != 1 || batches[0][0].EventID != firstID {
		t.Fatalf("inserted batches = %v, want only first event", batches)
	}
	commits := reader.commitSnapshot()
	if len(commits) != 1 || len(commits[0]) != 2 {
		t.Fatalf("commit calls = %v, want both pending messages", commits)
	}
	consumed, _ := metrics.snapshot()
	if consumed != 1 {
		t.Fatalf("consumed = %d, want 1", consumed)
	}
	skipped, dedupErrors := metrics.dedupSnapshot()
	if skipped != 1 || dedupErrors != 0 {
		t.Fatalf("dedup skipped/errors = %d/%d, want 1/0", skipped, dedupErrors)
	}
	if dedup.markCalls != 1 || len(dedup.marked) != 1 || dedup.marked[0] != firstID {
		t.Fatalf("marked = %v (calls %d), want only first event", dedup.marked, dedup.markCalls)
	}
}

func TestRunDedupSkipsDuplicateInBatch(t *testing.T) {
	eventID := uuid.New()
	dedup := &fakeDedup{seen: map[uuid.UUID]bool{}}
	reader := newFakeReader(
		fetchStep{msg: testMessageWithID("first", 0, 1, eventID)},
		fetchStep{msg: testMessageWithID("duplicate", 1, 2, eventID)},
		fetchStep{err: context.Canceled},
	)
	repo := &fakeRepo{}
	metrics := &fakeMetrics{}
	consumer := New(reader, repo, Options{
		BatchSize:     2,
		FlushInterval: time.Hour,
		Dedup:         dedup,
	}, metrics, discardLogger())

	if err := consumer.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	batches := repo.snapshot()
	if len(batches) != 1 || len(batches[0]) != 1 || batches[0][0].EventID != eventID {
		t.Fatalf("inserted batches = %v, want one event", batches)
	}
	commits := reader.commitSnapshot()
	if len(commits) != 1 || len(commits[0]) != 2 {
		t.Fatalf("commit calls = %v, want both pending messages", commits)
	}
	consumed, _ := metrics.snapshot()
	if consumed != 1 {
		t.Fatalf("consumed = %d, want 1", consumed)
	}
	skipped, dedupErrors := metrics.dedupSnapshot()
	if skipped != 1 || dedupErrors != 0 {
		t.Fatalf("dedup skipped/errors = %d/%d, want 1/0", skipped, dedupErrors)
	}
	if dedup.markCalls != 1 || len(dedup.marked) != 1 || dedup.marked[0] != eventID {
		t.Fatalf("marked = %v (calls %d), want one mark", dedup.marked, dedup.markCalls)
	}
}

func TestRunDedupFailOpen(t *testing.T) {
	eventID := uuid.New()
	dedup := &fakeDedup{
		seenErr: errors.New("seen failed"),
		markErr: errors.New("mark failed"),
	}
	reader := newFakeReader(
		fetchStep{msg: testMessageWithID("open", 0, 1, eventID)},
		fetchStep{err: context.Canceled},
	)
	repo := &fakeRepo{}
	metrics := &fakeMetrics{}
	consumer := New(reader, repo, Options{
		BatchSize:     1,
		FlushInterval: time.Hour,
		Dedup:         dedup,
	}, metrics, discardLogger())

	if err := consumer.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	batches := repo.snapshot()
	if len(batches) != 1 || len(batches[0]) != 1 || batches[0][0].EventID != eventID {
		t.Fatalf("inserted batches = %v, want event to fail open", batches)
	}
	if commits := reader.commitSnapshot(); len(commits) != 1 {
		t.Fatalf("commit calls = %d, want 1", len(commits))
	}
	consumed, _ := metrics.snapshot()
	if consumed != 1 {
		t.Fatalf("consumed = %d, want 1", consumed)
	}
	skipped, dedupErrors := metrics.dedupSnapshot()
	if skipped != 0 || dedupErrors != 2 {
		t.Fatalf("dedup skipped/errors = %d/%d, want 0/2", skipped, dedupErrors)
	}
}

func TestRunDedupMarkAfterInsert(t *testing.T) {
	var order []string
	dedup := &fakeDedup{onMark: func() {
		order = append(order, "mark")
	}}
	reader := newFakeReader(
		fetchStep{msg: testMessageWithID("ordered", 0, 1, uuid.New())},
		fetchStep{err: context.Canceled},
	)
	reader.onCommit = func() {
		order = append(order, "commit")
	}
	repo := &fakeRepo{onInsert: func() {
		order = append(order, "insert")
	}}
	metrics := &fakeMetrics{}
	consumer := New(reader, repo, Options{
		BatchSize:     1,
		FlushInterval: time.Hour,
		Dedup:         dedup,
	}, metrics, discardLogger())

	if err := consumer.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	want := []string{"insert", "mark", "commit"}
	if len(order) != len(want) {
		t.Fatalf("order = %v, want %v", order, want)
	}
	for i, step := range want {
		if order[i] != step {
			t.Fatalf("order = %v, want %v", order, want)
		}
	}
}

func TestRunDedupMarkErrorStillCommits(t *testing.T) {
	dedup := &fakeDedup{markErr: errors.New("mark failed")}
	reader := newFakeReader(
		fetchStep{msg: testMessageWithID("markerr", 0, 1, uuid.New())},
		fetchStep{err: context.Canceled},
	)
	repo := &fakeRepo{}
	metrics := &fakeMetrics{}
	consumer := New(reader, repo, Options{
		BatchSize:     1,
		FlushInterval: time.Hour,
		Dedup:         dedup,
	}, metrics, discardLogger())

	if err := consumer.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	batches := repo.snapshot()
	if len(batches) != 1 || len(batches[0]) != 1 {
		t.Fatalf("inserted batches = %v, want one event", batches)
	}
	if commits := reader.commitSnapshot(); len(commits) != 1 {
		t.Fatalf("commit calls = %d, want 1", len(commits))
	}
	consumed, _ := metrics.snapshot()
	if consumed != 1 {
		t.Fatalf("consumed = %d, want 1", consumed)
	}
	skipped, dedupErrors := metrics.dedupSnapshot()
	if skipped != 0 || dedupErrors != 1 {
		t.Fatalf("dedup skipped/errors = %d/%d, want 0/1", skipped, dedupErrors)
	}
}

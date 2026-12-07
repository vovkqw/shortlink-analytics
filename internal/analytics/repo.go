package analytics

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/vovkqw/shortlink-analytics/internal/events"
)

const insertTimeout = 2 * time.Second

// Repo writes click events to ClickHouse.
type Repo struct {
	conn   clickhouse.Conn
	logger *slog.Logger
}

// NewRepo returns a ClickHouse-backed event repository.
func NewRepo(conn clickhouse.Conn, logger *slog.Logger) *Repo {
	if logger == nil {
		logger = slog.Default()
	}
	return &Repo{conn: conn, logger: logger}
}

// InsertBatch inserts events as one ClickHouse batch.
func (r *Repo) InsertBatch(ctx context.Context, evs []events.ClickEvent) error {
	if len(evs) == 0 {
		return nil
	}

	if r.conn == nil {
		err := errors.New("analytics: insert batch: connection is nil")
		r.logInsertError(err, len(evs))
		return err
	}

	insertCtx, cancel := context.WithTimeout(ctx, insertTimeout)
	defer cancel()

	batch, err := r.conn.PrepareBatch(insertCtx,
		"INSERT INTO clicks (event_id, link_code, clicked_at, ip_hash, user_agent, referer, device)")
	if err != nil {
		err = fmt.Errorf("analytics: insert batch: prepare: %w", err)
		r.logInsertError(err, len(evs))
		return err
	}
	defer func() {
		_ = batch.Close()
	}()

	for _, event := range evs {
		if err := batch.Append(
			event.EventID,
			event.Code,
			event.ClickedAt.UTC(),
			event.IPHash,
			event.UserAgent,
			event.Referer,
			event.Device,
		); err != nil {
			err = fmt.Errorf("analytics: insert batch: append: %w", err)
			r.logInsertError(err, len(evs))
			return err
		}
	}

	if err := batch.Send(); err != nil {
		err = fmt.Errorf("analytics: insert batch: send: %w", err)
		r.logInsertError(err, len(evs))
		return err
	}

	return nil
}

func (r *Repo) logInsertError(err error, rows int) {
	r.logger.Error("clickhouse insert batch failed", "error", err, "rows", rows)
}

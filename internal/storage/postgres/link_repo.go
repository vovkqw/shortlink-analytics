package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/vovkqw/shortlink-analytics/internal/link"
)

// LinkRepository stores links in PostgreSQL.
type LinkRepository struct {
	pool *pgxpool.Pool
}

var _ link.Repository = (*LinkRepository)(nil)

// NewLinkRepository returns a PostgreSQL-backed link repository.
func NewLinkRepository(pool *pgxpool.Pool) *LinkRepository {
	return &LinkRepository{pool: pool}
}

// Create inserts a link and returns it with generated fields populated.
func (r *LinkRepository) Create(ctx context.Context, l link.Link) (link.Link, error) {
	err := r.pool.QueryRow(ctx,
		`INSERT INTO links (code, target_url, expires_at) VALUES ($1, $2, $3)
		 RETURNING id, created_at, disabled`,
		l.Code, l.TargetURL, l.ExpiresAt,
	).Scan(&l.ID, &l.CreatedAt, &l.Disabled)
	if err != nil {
		return link.Link{}, wrapRepositoryError("insert link", err)
	}

	return l, nil
}

// GetByCode returns a link by code without checking expiration or disabled state.
func (r *LinkRepository) GetByCode(ctx context.Context, code string) (link.Link, error) {
	var (
		l         link.Link
		expiresAt *time.Time
	)

	err := r.pool.QueryRow(ctx,
		`SELECT id, code, target_url, created_at, expires_at, disabled
		 FROM links WHERE code = $1`,
		code,
	).Scan(&l.ID, &l.Code, &l.TargetURL, &l.CreatedAt, &expiresAt, &l.Disabled)
	if errors.Is(err, pgx.ErrNoRows) {
		return link.Link{}, link.ErrNotFound
	}
	if err != nil {
		return link.Link{}, wrapRepositoryError("get link by code", err)
	}

	l.ExpiresAt = expiresAt
	return l, nil
}

// SetDisabled updates the disabled flag of a link.
func (r *LinkRepository) SetDisabled(ctx context.Context, code string, disabled bool) error {
	tag, err := r.pool.Exec(ctx,
		`UPDATE links SET disabled = $2 WHERE code = $1`,
		code, disabled,
	)
	if err != nil {
		return wrapRepositoryError("set link disabled", err)
	}
	if tag.RowsAffected() == 0 {
		return link.ErrNotFound
	}

	return nil
}

// wrapRepositoryError preserves domain and PostgreSQL errors while marking
// connection and pool failures as unavailable.
func wrapRepositoryError(op string, err error) error {
	if isUnavailableError(err) {
		return fmt.Errorf("%s: %w: %w", op, link.ErrUnavailable, err)
	}
	return fmt.Errorf("%s: %w", op, err)
}

func isUnavailableError(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return strings.HasPrefix(pgErr.Code, "08") ||
			pgErr.Code == "57P01" ||
			pgErr.Code == "57P02" ||
			pgErr.Code == "57P03"
	}
	if errors.Is(err, pgx.ErrNoRows) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	return true
}

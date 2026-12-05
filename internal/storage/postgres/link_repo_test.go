package postgres

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/vovkqw/shortlink-analytics/internal/link"
)

func TestIsUnavailableError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "connection exception 08006",
			err:  &pgconn.PgError{Code: "08006"},
			want: true,
		},
		{
			name: "connection exception 08001",
			err:  &pgconn.PgError{Code: "08001"},
			want: true,
		},
		{
			name: "admin shutdown 57P01",
			err:  &pgconn.PgError{Code: "57P01"},
			want: true,
		},
		{
			name: "crash shutdown 57P02",
			err:  &pgconn.PgError{Code: "57P02"},
			want: true,
		},
		{
			name: "cannot connect now 57P03",
			err:  &pgconn.PgError{Code: "57P03"},
			want: true,
		},
		{
			name: "unique violation 23505",
			err:  &pgconn.PgError{Code: "23505"},
			want: false,
		},
		{
			name: "foreign key violation 23503",
			err:  &pgconn.PgError{Code: "23503"},
			want: false,
		},
		{
			name: "no rows",
			err:  pgx.ErrNoRows,
			want: false,
		},
		{
			name: "context canceled",
			err:  context.Canceled,
			want: false,
		},
		{
			name: "context deadline exceeded",
			err:  context.DeadlineExceeded,
			want: false,
		},
		{
			name: "generic connection error",
			err:  errors.New("dial tcp 127.0.0.1:5432: connect: connection refused"),
			want: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isUnavailableError(tt.err); got != tt.want {
				t.Fatalf("isUnavailableError(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

func TestWrapRepositoryError(t *testing.T) {
	for _, code := range []string{"08006", "57P01", "57P02", "57P03"} {
		t.Run(code, func(t *testing.T) {
			original := &pgconn.PgError{Code: code, Message: "connection failure"}
			wrapped := wrapRepositoryError("query", original)

			if !errors.Is(wrapped, link.ErrUnavailable) {
				t.Fatalf("wrapRepositoryError() = %v, want ErrUnavailable", wrapped)
			}
			if !strings.Contains(wrapped.Error(), "connection failure") {
				t.Fatalf("wrapRepositoryError() = %q, want original error text", wrapped)
			}
			if !strings.Contains(wrapped.Error(), code) {
				t.Fatalf("wrapRepositoryError() = %q, want SQLSTATE %q", wrapped, code)
			}
		})
	}

	t.Run("unique violation remains inspectable", func(t *testing.T) {
		original := &pgconn.PgError{Code: "23505", Message: "duplicate key value violates unique constraint"}
		wrapped := wrapRepositoryError("insert link", original)

		if errors.Is(wrapped, link.ErrUnavailable) {
			t.Fatalf("wrapRepositoryError() = %v, want not ErrUnavailable", wrapped)
		}
		var got *pgconn.PgError
		if !errors.As(wrapped, &got) {
			t.Fatalf("wrapRepositoryError() = %v, want wrapped *pgconn.PgError", wrapped)
		}
		if got.Code != "23505" {
			t.Fatalf("wrapped PgError code = %q, want 23505", got.Code)
		}
	})

	t.Run("no rows remains domain error", func(t *testing.T) {
		wrapped := wrapRepositoryError("get link by code", pgx.ErrNoRows)
		if errors.Is(wrapped, link.ErrUnavailable) {
			t.Fatalf("wrapRepositoryError() = %v, want not ErrUnavailable", wrapped)
		}
		if !errors.Is(wrapped, pgx.ErrNoRows) {
			t.Fatalf("wrapRepositoryError() = %v, want pgx.ErrNoRows", wrapped)
		}
	})

	t.Run("context canceled remains inspectable", func(t *testing.T) {
		wrapped := wrapRepositoryError("get link by code", context.Canceled)
		if errors.Is(wrapped, link.ErrUnavailable) {
			t.Fatalf("wrapRepositoryError() = %v, want not ErrUnavailable", wrapped)
		}
		if !errors.Is(wrapped, context.Canceled) {
			t.Fatalf("wrapRepositoryError() = %v, want context.Canceled", wrapped)
		}
	})

	t.Run("context deadline remains inspectable", func(t *testing.T) {
		wrapped := wrapRepositoryError("get link by code", context.DeadlineExceeded)
		if errors.Is(wrapped, link.ErrUnavailable) {
			t.Fatalf("wrapRepositoryError() = %v, want not ErrUnavailable", wrapped)
		}
		if !errors.Is(wrapped, context.DeadlineExceeded) {
			t.Fatalf("wrapRepositoryError() = %v, want context.DeadlineExceeded", wrapped)
		}
	})

	t.Run("generic error is unavailable", func(t *testing.T) {
		const detail = "dial tcp 127.0.0.1:5432: connect: connection refused"
		wrapped := wrapRepositoryError("get link by code", errors.New(detail))

		if !errors.Is(wrapped, link.ErrUnavailable) {
			t.Fatalf("wrapRepositoryError() = %v, want ErrUnavailable", wrapped)
		}
		if !strings.Contains(wrapped.Error(), detail) {
			t.Fatalf("wrapRepositoryError() = %q, want original error text", wrapped)
		}
	})
}

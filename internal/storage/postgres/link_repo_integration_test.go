//go:build integration

package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/vovkqw/shortlink-analytics/internal/link"
)

type repoTestEnv struct {
	ctx  context.Context
	pool *pgxpool.Pool
	repo *LinkRepository
}

func newRepoTestEnv(t *testing.T) *repoTestEnv {
	t.Helper()

	ctx := context.Background()
	pool, err := New(ctx, testDSN)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	// Registered first: LIFO runs TRUNCATE before the pool is closed.
	t.Cleanup(pool.Close)
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := pool.Exec(cleanupCtx, `TRUNCATE links RESTART IDENTITY`); err != nil {
			t.Errorf("cleanup: truncate links: %v", err)
		}
	})

	return &repoTestEnv{
		ctx:  ctx,
		pool: pool,
		repo: NewLinkRepository(pool),
	}
}

func newTestCode(t *testing.T) string {
	t.Helper()

	code, err := link.GenerateCode(10)
	if err != nil {
		t.Fatalf("GenerateCode() error = %v", err)
	}
	return code
}

func TestLinkRepoCreateGet(t *testing.T) {
	env := newRepoTestEnv(t)
	code := newTestCode(t)
	expiresAt := time.Now().UTC().Add(24 * time.Hour).Truncate(time.Microsecond)

	created, err := env.repo.Create(env.ctx, link.Link{
		Code:      code,
		TargetURL: "https://example.com/create-get",
		ExpiresAt: &expiresAt,
	})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if created.ID <= 0 {
		t.Fatalf("Create().ID = %d, want > 0", created.ID)
	}
	if created.CreatedAt.IsZero() {
		t.Fatal("Create().CreatedAt is zero")
	}
	if created.Code != code || created.TargetURL != "https://example.com/create-get" {
		t.Fatalf("Create() = %+v, want code/target", created)
	}
	if created.ExpiresAt == nil || !created.ExpiresAt.Equal(expiresAt) {
		t.Fatalf("Create().ExpiresAt = %v, want %v", created.ExpiresAt, expiresAt)
	}
	if created.Disabled {
		t.Fatal("Create().Disabled = true, want false")
	}

	got, err := env.repo.GetByCode(env.ctx, code)
	if err != nil {
		t.Fatalf("GetByCode() error = %v", err)
	}
	if got.ID != created.ID || got.Code != created.Code || got.TargetURL != created.TargetURL {
		t.Fatalf("GetByCode() = %+v, want %+v", got, created)
	}
	if !got.CreatedAt.Equal(created.CreatedAt) {
		t.Fatalf("GetByCode().CreatedAt = %v, want %v", got.CreatedAt, created.CreatedAt)
	}
	if got.ExpiresAt == nil || !got.ExpiresAt.Equal(expiresAt) {
		t.Fatalf("GetByCode().ExpiresAt = %v, want %v", got.ExpiresAt, expiresAt)
	}
	if got.Disabled {
		t.Fatal("GetByCode().Disabled = true, want false")
	}
}

func TestLinkRepoDuplicateCode(t *testing.T) {
	env := newRepoTestEnv(t)
	code := newTestCode(t)

	if _, err := env.repo.Create(env.ctx, link.Link{
		Code:      code,
		TargetURL: "https://example.com/duplicate-first",
	}); err != nil {
		t.Fatalf("first Create() error = %v", err)
	}

	_, err := env.repo.Create(env.ctx, link.Link{
		Code:      code,
		TargetURL: "https://example.com/duplicate-second",
	})
	if err == nil {
		t.Fatal("second Create() error = nil, want unique violation")
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
		t.Fatalf("second Create() error = %v, want *pgconn.PgError 23505", err)
	}

	svc := link.NewService(env.repo, 0)
	_, err = svc.Create(env.ctx, link.CreateInput{
		URL:        "https://example.com/duplicate-service",
		CustomCode: code,
	})
	if !errors.Is(err, link.ErrCodeTaken) {
		t.Fatalf("service Create() error = %v, want ErrCodeTaken", err)
	}
}

func TestLinkRepoGetNotFound(t *testing.T) {
	env := newRepoTestEnv(t)

	_, err := env.repo.GetByCode(env.ctx, newTestCode(t))
	if !errors.Is(err, link.ErrNotFound) {
		t.Fatalf("GetByCode() error = %v, want ErrNotFound", err)
	}
}

func TestLinkRepoSetDisabled(t *testing.T) {
	env := newRepoTestEnv(t)
	code := newTestCode(t)

	if _, err := env.repo.Create(env.ctx, link.Link{
		Code:      code,
		TargetURL: "https://example.com/disabled",
	}); err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	for _, disabled := range []bool{true, false} {
		if err := env.repo.SetDisabled(env.ctx, code, disabled); err != nil {
			t.Fatalf("SetDisabled(%v) error = %v", disabled, err)
		}
		got, err := env.repo.GetByCode(env.ctx, code)
		if err != nil {
			t.Fatalf("GetByCode() after SetDisabled(%v) error = %v", disabled, err)
		}
		if got.Disabled != disabled {
			t.Fatalf("GetByCode().Disabled = %v, want %v", got.Disabled, disabled)
		}
	}

	if err := env.repo.SetDisabled(env.ctx, newTestCode(t), true); !errors.Is(err, link.ErrNotFound) {
		t.Fatalf("SetDisabled(unknown) error = %v, want ErrNotFound", err)
	}
}

func TestLinkRepoExpiresAt(t *testing.T) {
	env := newRepoTestEnv(t)
	now := time.Now().UTC().Truncate(time.Microsecond)
	tests := []struct {
		name      string
		expiresAt time.Time
	}{
		{name: "future", expiresAt: now.Add(24 * time.Hour)},
		{name: "past", expiresAt: now.Add(-24 * time.Hour)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			code := newTestCode(t)
			created, err := env.repo.Create(env.ctx, link.Link{
				Code:      code,
				TargetURL: "https://example.com/expires",
				ExpiresAt: &tt.expiresAt,
			})
			if err != nil {
				t.Fatalf("Create() error = %v", err)
			}
			if created.ExpiresAt == nil || !created.ExpiresAt.Equal(tt.expiresAt) {
				t.Fatalf("Create().ExpiresAt = %v, want %v", created.ExpiresAt, tt.expiresAt)
			}
			got, err := env.repo.GetByCode(env.ctx, code)
			if err != nil {
				t.Fatalf("GetByCode() error = %v", err)
			}
			if got.ExpiresAt == nil || !got.ExpiresAt.Equal(tt.expiresAt) {
				t.Fatalf("GetByCode().ExpiresAt = %v, want %v", got.ExpiresAt, tt.expiresAt)
			}
			if got.Disabled {
				t.Fatal("GetByCode().Disabled = true, want false")
			}
		})
	}
}

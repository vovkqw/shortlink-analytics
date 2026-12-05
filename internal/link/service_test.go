package link

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

type fakeRepository struct {
	createCalls       int
	getCalls          int
	setDisabledCalls  int
	createInputs      []Link
	getCodes          []string
	setDisabledCodes  []string
	setDisabledValues []bool
	createFn          func(Link) (Link, error)
	getByCodeFn       func(string) (Link, error)
	setDisabledFn     func(string, bool) error
}

func (f *fakeRepository) Create(_ context.Context, l Link) (Link, error) {
	f.createCalls++
	f.createInputs = append(f.createInputs, l)
	if f.createFn == nil {
		return l, nil
	}
	return f.createFn(l)
}

func (f *fakeRepository) GetByCode(_ context.Context, code string) (Link, error) {
	f.getCalls++
	f.getCodes = append(f.getCodes, code)
	if f.getByCodeFn == nil {
		return Link{}, ErrNotFound
	}
	return f.getByCodeFn(code)
}

func (f *fakeRepository) SetDisabled(_ context.Context, code string, disabled bool) error {
	f.setDisabledCalls++
	f.setDisabledCodes = append(f.setDisabledCodes, code)
	f.setDisabledValues = append(f.setDisabledValues, disabled)
	if f.setDisabledFn == nil {
		return nil
	}
	return f.setDisabledFn(code, disabled)
}

type fakeCache struct {
	delCalls int
	delCodes []string
	canceled []bool
	delFn    func(string) error
}

func (f *fakeCache) Del(ctx context.Context, code string) error {
	f.delCalls++
	f.delCodes = append(f.delCodes, code)
	f.canceled = append(f.canceled, ctx.Err() != nil)
	if f.delFn == nil {
		return nil
	}
	return f.delFn(code)
}

func uniqueViolation() error {
	return &pgconn.PgError{Code: "23505", Message: "duplicate key value violates unique constraint"}
}

func TestServiceCreateWithGeneratedCode(t *testing.T) {
	createdAt := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	expiresAt := createdAt.Add(2 * time.Hour)

	repo := &fakeRepository{
		createFn: func(l Link) (Link, error) {
			return Link{
				ID:        42,
				Code:      l.Code,
				TargetURL: l.TargetURL,
				CreatedAt: createdAt,
				ExpiresAt: l.ExpiresAt,
				Disabled:  l.Disabled,
			}, nil
		},
	}
	svc := NewService(repo, 7)

	got, err := svc.Create(context.Background(), CreateInput{
		URL:       "https://example.com/path",
		ExpiresAt: &expiresAt,
	})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	if got.ID != 42 {
		t.Fatalf("Create().ID = %d, want 42", got.ID)
	}
	if len(got.Code) != 7 {
		t.Fatalf("len(Create().Code) = %d, want 7", len(got.Code))
	}
	if got.TargetURL != "https://example.com/path" {
		t.Fatalf("Create().TargetURL = %q", got.TargetURL)
	}
	if !got.CreatedAt.Equal(createdAt) {
		t.Fatalf("Create().CreatedAt = %v, want %v", got.CreatedAt, createdAt)
	}
	if got.ExpiresAt == nil || !got.ExpiresAt.Equal(expiresAt) {
		t.Fatalf("Create().ExpiresAt = %v, want %v", got.ExpiresAt, expiresAt)
	}
	if got.Disabled {
		t.Fatal("Create().Disabled = true, want false")
	}
	if repo.createCalls != 1 {
		t.Fatalf("repo.Create calls = %d, want 1", repo.createCalls)
	}
	if repo.createInputs[0].TargetURL != "https://example.com/path" {
		t.Fatalf("repo.Create input TargetURL = %q", repo.createInputs[0].TargetURL)
	}
}

func TestServiceCreateRetriesUniqueViolations(t *testing.T) {
	repo := &fakeRepository{}
	repo.createFn = func(l Link) (Link, error) {
		if repo.createCalls <= 2 {
			return Link{}, uniqueViolation()
		}
		return Link{ID: 7, Code: l.Code, CreatedAt: time.Now()}, nil
	}
	svc := NewService(repo, 7)

	got, err := svc.Create(context.Background(), CreateInput{URL: "https://example.com/retry"})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if got.ID != 7 {
		t.Fatalf("Create().ID = %d, want 7", got.ID)
	}
	if repo.createCalls != 3 {
		t.Fatalf("repo.Create calls = %d, want 3", repo.createCalls)
	}

	seen := make(map[string]struct{}, len(repo.createInputs))
	for _, in := range repo.createInputs {
		if len(in.Code) != 7 {
			t.Fatalf("generated code %q has length %d, want 7", in.Code, len(in.Code))
		}
		if _, ok := seen[in.Code]; ok {
			t.Fatalf("duplicate generated code %q across attempts", in.Code)
		}
		seen[in.Code] = struct{}{}
	}
}

func TestServiceCreateExhaustsAttempts(t *testing.T) {
	repo := &fakeRepository{
		createFn: func(Link) (Link, error) {
			return Link{}, uniqueViolation()
		},
	}
	svc := NewService(repo, 7)

	_, err := svc.Create(context.Background(), CreateInput{URL: "https://example.com/collision"})
	if err == nil {
		t.Fatal("Create() error = nil, want error")
	}
	if !strings.Contains(err.Error(), "generate unique code:") {
		t.Fatalf("Create() error = %q, want generate unique code prefix", err)
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
		t.Fatalf("Create() error = %v, want wrapped 23505", err)
	}
	if repo.createCalls != 5 {
		t.Fatalf("repo.Create calls = %d, want 5", repo.createCalls)
	}
}

func TestServiceCreateCustomCodeUsesExactCode(t *testing.T) {
	repo := &fakeRepository{
		createFn: func(l Link) (Link, error) {
			return Link{ID: 9, Code: l.Code, CreatedAt: time.Now()}, nil
		},
	}
	svc := NewService(repo, 7)

	got, err := svc.Create(context.Background(), CreateInput{
		URL:        "https://example.com/custom",
		CustomCode: "MyCode1",
	})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if got.Code != "MyCode1" {
		t.Fatalf("Create().Code = %q, want MyCode1", got.Code)
	}
	if repo.createCalls != 1 {
		t.Fatalf("repo.Create calls = %d, want 1", repo.createCalls)
	}
	if repo.createInputs[0].Code != "MyCode1" {
		t.Fatalf("repo.Create input Code = %q, want MyCode1", repo.createInputs[0].Code)
	}
}

func TestServiceCreateCustomCodeTaken(t *testing.T) {
	repo := &fakeRepository{
		createFn: func(Link) (Link, error) {
			return Link{}, uniqueViolation()
		},
	}
	svc := NewService(repo, 7)

	_, err := svc.Create(context.Background(), CreateInput{
		URL:        "https://example.com/custom",
		CustomCode: "MyCode1",
	})
	if !errors.Is(err, ErrCodeTaken) {
		t.Fatalf("Create() error = %v, want ErrCodeTaken", err)
	}
	if repo.createCalls != 1 {
		t.Fatalf("repo.Create calls = %d, want 1", repo.createCalls)
	}
}

func TestServiceCreateWrapsRepositoryError(t *testing.T) {
	sentinel := errors.New("database unavailable")
	repo := &fakeRepository{
		createFn: func(Link) (Link, error) {
			return Link{}, sentinel
		},
	}
	svc := NewService(repo, 7)

	_, err := svc.Create(context.Background(), CreateInput{URL: "https://example.com/error"})
	if !errors.Is(err, sentinel) {
		t.Fatalf("Create() error = %v, want wrapped sentinel", err)
	}
	if errors.Is(err, ErrCodeTaken) {
		t.Fatalf("Create() error = %v, want not ErrCodeTaken", err)
	}
	if repo.createCalls != 1 {
		t.Fatalf("repo.Create calls = %d, want 1", repo.createCalls)
	}
}

func TestServiceCreateUsesDefaultCodeLength(t *testing.T) {
	for _, codeLength := range []int{0, -5} {
		repo := &fakeRepository{}
		svc := NewService(repo, codeLength)

		if _, err := svc.Create(context.Background(), CreateInput{URL: "https://example.com/default"}); err != nil {
			t.Fatalf("Create() with codeLength %d error = %v", codeLength, err)
		}
		if got := len(repo.createInputs[0].Code); got != DefaultCodeLength {
			t.Fatalf("code length = %d, want %d for constructor arg %d", got, DefaultCodeLength, codeLength)
		}
	}
}

func TestServiceSetDisabledInvalidatesCache(t *testing.T) {
	repo := &fakeRepository{}
	cache := &fakeCache{}
	svc := NewService(repo, 7, WithCache(cache))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := svc.SetDisabled(ctx, "abc123", true); err != nil {
		t.Fatalf("SetDisabled() error = %v", err)
	}
	if repo.setDisabledCalls != 1 {
		t.Fatalf("repo.SetDisabled calls = %d, want 1", repo.setDisabledCalls)
	}
	if repo.setDisabledCodes[0] != "abc123" || !repo.setDisabledValues[0] {
		t.Fatalf("repo.SetDisabled args = %q/%v, want abc123/true", repo.setDisabledCodes[0], repo.setDisabledValues[0])
	}
	if cache.delCalls != 1 {
		t.Fatalf("cache.Del calls = %d, want 1", cache.delCalls)
	}
	if cache.delCodes[0] != "abc123" {
		t.Fatalf("cache.Del code = %q, want abc123", cache.delCodes[0])
	}
	if cache.canceled[0] {
		t.Fatal("cache.Del context was canceled, want detached context")
	}
}

func TestServiceSetDisabledRepositoryErrorSkipsCache(t *testing.T) {
	repoErr := errors.New("repository unavailable")
	repo := &fakeRepository{
		setDisabledFn: func(string, bool) error {
			return repoErr
		},
	}
	cache := &fakeCache{}
	svc := NewService(repo, 7, WithCache(cache))

	err := svc.SetDisabled(context.Background(), "abc123", true)
	if !errors.Is(err, repoErr) {
		t.Fatalf("SetDisabled() error = %v, want repository error", err)
	}
	if repo.setDisabledCalls != 1 {
		t.Fatalf("repo.SetDisabled calls = %d, want 1", repo.setDisabledCalls)
	}
	if cache.delCalls != 0 {
		t.Fatalf("cache.Del calls = %d, want 0", cache.delCalls)
	}
}

func TestServiceSetDisabledCacheError(t *testing.T) {
	cacheErr := errors.New("redis unavailable")
	repo := &fakeRepository{}
	cache := &fakeCache{
		delFn: func(string) error {
			return cacheErr
		},
	}
	svc := NewService(repo, 7, WithCache(cache))

	err := svc.SetDisabled(context.Background(), "abc123", true)
	if !errors.Is(err, cacheErr) {
		t.Fatalf("SetDisabled() error = %v, want cache error", err)
	}
	if !strings.Contains(err.Error(), "invalidate link cache:") {
		t.Fatalf("SetDisabled() error = %q, want invalidation prefix", err)
	}
	if repo.setDisabledCalls != 1 {
		t.Fatalf("repo.SetDisabled calls = %d, want 1", repo.setDisabledCalls)
	}
	if cache.delCalls != 1 {
		t.Fatalf("cache.Del calls = %d, want 1", cache.delCalls)
	}
}

func TestServiceSetDisabledWithoutCache(t *testing.T) {
	repo := &fakeRepository{}
	svc := NewService(repo, 7)

	if err := svc.SetDisabled(context.Background(), "abc123", false); err != nil {
		t.Fatalf("SetDisabled() error = %v", err)
	}
	if repo.setDisabledCalls != 1 {
		t.Fatalf("repo.SetDisabled calls = %d, want 1", repo.setDisabledCalls)
	}
	if repo.setDisabledCodes[0] != "abc123" || repo.setDisabledValues[0] {
		t.Fatalf("repo.SetDisabled args = %q/%v, want abc123/false", repo.setDisabledCodes[0], repo.setDisabledValues[0])
	}
}

func TestServiceGetPropagatesNotFound(t *testing.T) {
	repo := &fakeRepository{
		getByCodeFn: func(string) (Link, error) {
			return Link{}, ErrNotFound
		},
	}
	svc := NewService(repo, 7)

	_, err := svc.Get(context.Background(), "missing")
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get() error = %v, want ErrNotFound", err)
	}
	if repo.getCalls != 1 {
		t.Fatalf("repo.GetByCode calls = %d, want 1", repo.getCalls)
	}
	if repo.getCodes[0] != "missing" {
		t.Fatalf("repo.GetByCode code = %q, want missing", repo.getCodes[0])
	}
}

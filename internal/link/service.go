package link

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

const maxCreateAttempts = 5

// CreateInput describes a link creation request.
type CreateInput struct {
	URL        string
	ExpiresAt  *time.Time
	CustomCode string
}

// CacheInvalidator removes a link from the read-through cache.
type CacheInvalidator interface {
	Del(ctx context.Context, code string) error
}

// Option configures a link service.
type Option func(*Service)

// WithCache enables cache invalidation when a link changes.
func WithCache(cache CacheInvalidator) Option {
	return func(s *Service) {
		s.cache = cache
	}
}

// Service implements link creation and lookup.
type Service struct {
	repo       Repository
	codeLength int
	cache      CacheInvalidator
}

// NewService returns a link service. A non-positive codeLength falls back to DefaultCodeLength.
func NewService(repo Repository, codeLength int, opts ...Option) *Service {
	if codeLength <= 0 {
		codeLength = DefaultCodeLength
	}
	svc := &Service{repo: repo, codeLength: codeLength}
	for _, opt := range opts {
		if opt != nil {
			opt(svc)
		}
	}
	return svc
}

// Create creates a link with either a generated or a custom code.
func (s *Service) Create(ctx context.Context, in CreateInput) (Link, error) {
	link := Link{
		TargetURL: in.URL,
		ExpiresAt: in.ExpiresAt,
	}

	if in.CustomCode != "" {
		link.Code = in.CustomCode
		created, err := s.repo.Create(ctx, link)
		if err != nil {
			if isUniqueViolation(err) {
				return Link{}, ErrCodeTaken
			}
			return Link{}, fmt.Errorf("create link: %w", err)
		}
		return created, nil
	}

	var lastErr error
	for range maxCreateAttempts {
		code, err := GenerateCode(s.codeLength)
		if err != nil {
			return Link{}, fmt.Errorf("generate code: %w", err)
		}
		link.Code = code

		created, err := s.repo.Create(ctx, link)
		if err == nil {
			return created, nil
		}
		lastErr = err

		if !isUniqueViolation(err) {
			return Link{}, fmt.Errorf("create link: %w", err)
		}
	}

	return Link{}, fmt.Errorf("generate unique code: %w", lastErr)
}

// Get returns a link by code without checking expiration or the disabled flag.
func (s *Service) Get(ctx context.Context, code string) (Link, error) {
	return s.repo.GetByCode(ctx, code)
}

// SetDisabled updates the disabled flag and invalidates the cached link.
func (s *Service) SetDisabled(ctx context.Context, code string, disabled bool) error {
	if err := s.repo.SetDisabled(ctx, code, disabled); err != nil {
		return err
	}
	if s.cache == nil {
		return nil
	}

	// Invalidation must survive request cancellation after the update succeeded.
	if err := s.cache.Del(context.WithoutCancel(ctx), code); err != nil {
		return fmt.Errorf("invalidate link cache: %w", err)
	}
	return nil
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

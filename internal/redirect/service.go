// Package redirect resolves short link codes using a read-through cache.
package redirect

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"

	"github.com/vovkqw/shortlink-analytics/internal/link"
	"github.com/vovkqw/shortlink-analytics/internal/observability"
	"golang.org/x/sync/singleflight"
)

const loadTimeout = 2 * time.Second

type resultSource string

const (
	sourceCache resultSource = "cache"
	sourceDB    resultSource = "db"
)

type loadResult struct {
	value  link.Link
	source resultSource
}

// Repository loads links from persistent storage.
type Repository interface {
	GetByCode(ctx context.Context, code string) (link.Link, error)
}

// Cache stores links with a TTL.
type Cache interface {
	Get(ctx context.Context, code string) (link.Link, bool, error)
	Set(ctx context.Context, code string, l link.Link, ttl time.Duration) error
	Del(ctx context.Context, code string) error
}

// Service resolves links through the cache with PostgreSQL as a fallback.
type Service struct {
	repo     Repository
	cache    Cache
	cacheTTL time.Duration
	logger   *slog.Logger
	metrics  *observability.CacheMetrics
	sf       singleflight.Group
}

// NewService returns a redirect service.
func NewService(repo Repository, cache Cache, cacheTTL time.Duration, logger *slog.Logger, metrics *observability.CacheMetrics) *Service {
	if logger == nil {
		logger = slog.Default()
	}
	return &Service{
		repo:     repo,
		cache:    cache,
		cacheTTL: cacheTTL,
		logger:   logger,
		metrics:  metrics,
	}
}

// Resolve returns a usable link by code or a domain error.
func (s *Service) Resolve(ctx context.Context, code string) (result link.Link, err error) {
	var redirectResult string
	defer func() {
		if err != nil && cancellationError(ctx, err) != nil {
			return
		}
		s.recordRedirect(redirectResult, err)
	}()

	now := time.Now().UTC()

	cached, hit, err := s.cache.Get(ctx, code)
	if err != nil {
		if cancelErr := cancellationError(ctx, err); cancelErr != nil {
			return link.Link{}, cancelErr
		}
		s.cacheError("get")
		s.logger.ErrorContext(ctx, "cache get failed", "error", err)

		// A failed initial lookup means fail-open directly to the repository.
		// A second cache attempt would duplicate the error metric and latency.
		found, source, resolveErr := s.resolveSingleflight(ctx, code, false)
		if resolveErr != nil {
			s.recordMissOnError(ctx, resolveErr)
			return link.Link{}, resolveErr
		}
		s.recordSource(source)
		redirectResult = redirectResultForSource(source)
		return found, nil
	}
	if hit {
		s.cacheHit()
		switch {
		case isExpired(cached, now):
			s.deleteCached(ctx, code)
			return link.Link{}, link.ErrExpired
		case cached.Disabled:
			s.deleteCached(ctx, code)
			return link.Link{}, link.ErrDisabled
		default:
			redirectResult = "hit_cache"
			s.logger.DebugContext(ctx, "link resolved", "source", "hit_cache")
			return cached, nil
		}
	}

	found, source, resolveErr := s.resolveSingleflight(ctx, code, true)
	if resolveErr != nil {
		s.recordMissOnError(ctx, resolveErr)
		return link.Link{}, resolveErr
	}
	s.recordSource(source)
	redirectResult = redirectResultForSource(source)
	return found, nil
}

func (s *Service) resolveSingleflight(ctx context.Context, code string, doubleCheck bool) (link.Link, resultSource, error) {
	resultCh := s.sf.DoChan(code, func() (any, error) {
		return s.load(ctx, code, doubleCheck)
	})

	select {
	case result := <-resultCh:
		if result.Err != nil {
			return link.Link{}, "", result.Err
		}
		loaded, ok := result.Val.(loadResult)
		if !ok {
			return link.Link{}, "", fmt.Errorf("redirect: unexpected singleflight result %T", result.Val)
		}
		return loaded.value, loaded.source, nil
	case <-ctx.Done():
		return link.Link{}, "", ctx.Err()
	}
}

func (s *Service) load(callerCtx context.Context, code string, doubleCheck bool) (result loadResult, err error) {
	runCtx, cancel := context.WithTimeout(context.WithoutCancel(callerCtx), loadTimeout)
	defer cancel()
	defer func() {
		recovered := recover()
		if recovered == nil {
			return
		}
		s.logger.ErrorContext(runCtx, "redirect load panic",
			"panic", recovered,
			"stack", string(debug.Stack()),
			"code", code,
		)
		result = loadResult{}
		err = fmt.Errorf("redirect load panic: %v", recovered)
	}()

	now := time.Now().UTC()

	if doubleCheck {
		cached, hit, cacheErr := s.cache.Get(runCtx, code)
		if cacheErr != nil {
			s.cacheError("get")
			s.logger.ErrorContext(runCtx, "cache get failed", "error", cacheErr)
		} else if hit {
			switch {
			case isExpired(cached, now):
				s.deleteCached(runCtx, code)
				return loadResult{}, link.ErrExpired
			case cached.Disabled:
				s.deleteCached(runCtx, code)
				return loadResult{}, link.ErrDisabled
			default:
				s.logger.DebugContext(runCtx, "link resolved", "source", "hit_cache")
				return loadResult{value: cached, source: sourceCache}, nil
			}
		}
	}

	found, err := s.repo.GetByCode(runCtx, code)
	if err != nil {
		return loadResult{}, err
	}

	switch {
	case isExpired(found, now):
		return loadResult{}, link.ErrExpired
	case found.Disabled:
		return loadResult{}, link.ErrDisabled
	}

	s.cacheLink(runCtx, code, found)
	s.logger.DebugContext(runCtx, "link resolved", "source", "hit_db")
	return loadResult{value: found, source: sourceDB}, nil
}

func (s *Service) cacheLink(ctx context.Context, code string, l link.Link) {
	ttl := s.cacheTTL
	if l.ExpiresAt != nil {
		untilExpiry := time.Until(l.ExpiresAt.UTC())
		if untilExpiry < ttl {
			ttl = untilExpiry
		}
	}
	if ttl <= 0 {
		return
	}

	if err := s.cache.Set(ctx, code, l, ttl); err != nil {
		s.cacheError("set")
		s.logger.ErrorContext(ctx, "cache set failed", "error", err)
	}
}

func (s *Service) deleteCached(ctx context.Context, code string) {
	if err := s.cache.Del(ctx, code); err != nil {
		s.cacheError("del")
		s.logger.ErrorContext(ctx, "cache delete failed", "error", err)
	}
}

func (s *Service) recordSource(source resultSource) {
	switch source {
	case sourceCache:
		s.cacheHit()
	case sourceDB:
		s.cacheMiss()
	}
}

func redirectResultForSource(source resultSource) string {
	if source == sourceCache {
		return "hit_cache"
	}
	return "hit_db"
}

func (s *Service) recordRedirect(result string, err error) {
	if s.metrics == nil || s.metrics.Redirects == nil {
		return
	}
	if result == "" {
		switch {
		case errors.Is(err, link.ErrNotFound):
			result = "not_found"
		case errors.Is(err, link.ErrExpired), errors.Is(err, link.ErrDisabled):
			result = "expired"
		default:
			result = "error"
		}
	}
	s.metrics.Redirect(result)
}

func (s *Service) recordMissOnError(ctx context.Context, err error) {
	if cancellationError(ctx, err) == nil {
		s.cacheMiss()
	}
}

func (s *Service) cacheHit() {
	if s.metrics != nil {
		s.metrics.Hits.Inc()
	}
}

func (s *Service) cacheMiss() {
	if s.metrics != nil {
		s.metrics.Misses.Inc()
	}
}

func (s *Service) cacheError(op string) {
	if s.metrics != nil && s.metrics.Errors != nil {
		s.metrics.Errors.WithLabelValues(op).Inc()
	}
}

func cancellationError(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	return nil
}

func isExpired(l link.Link, now time.Time) bool {
	return l.ExpiresAt != nil && !l.ExpiresAt.UTC().After(now)
}

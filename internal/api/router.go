package api

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/vovkqw/shortlink-analytics/internal/observability"
)

const requestTimeout = 15 * time.Second

// Deps contains the dependencies required by the HTTP router.
type Deps struct {
	Logger              *slog.Logger
	Links               LinkService
	Idempotency         IdempotencyStore
	LinkLookup          LinkGetter
	Stats               StatsRepository
	Redirects           RedirectService
	Publisher           Publisher
	CreateRateLimiter   *RateLimiter
	RedirectRateLimiter *RateLimiter
	IPHashKey           string
	APIKey              string
	PublicBaseURL       string
	TrustProxy          bool
	Health              http.HandlerFunc
	Ready               http.HandlerFunc
	Metrics             *observability.HTTPMetrics
}

// NewRouter builds the HTTP router with middleware, health checks and API routes.
func NewRouter(d Deps) http.Handler {
	logger := d.Logger
	if logger == nil {
		logger = slog.Default()
	}

	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(requestIDHeader)
	if d.TrustProxy {
		// RealIP is enabled only for explicitly trusted proxies (R-3).
		r.Use(middleware.RealIP) //nolint:staticcheck // Gated by TRUST_PROXY; untrusted X-Forwarded-For is not used.
	}
	if d.Metrics != nil {
		r.Use(metricsMiddleware(d.Metrics))
	}
	r.Use(requestLogger(logger))
	r.Use(recoverer(logger))
	r.Use(middleware.Timeout(requestTimeout))

	r.Get("/healthz", d.Health)
	r.Get("/readyz", d.Ready)
	redirectHandler := NewRedirectHandler(d.Redirects, d.Publisher, d.IPHashKey, logger)
	if d.RedirectRateLimiter != nil {
		r.Method(http.MethodGet, "/r/{code}", d.RedirectRateLimiter.Middleware(redirectHandler))
	} else {
		r.Get("/r/{code}", redirectHandler)
	}

	r.Route("/api/v1", func(r chi.Router) {
		r.Use(authMiddleware(d.APIKey))
		createHandler := NewCreateLinkHandler(d.Links, d.Idempotency, d.PublicBaseURL, logger)
		if d.CreateRateLimiter != nil {
			r.With(d.CreateRateLimiter.Middleware).Post("/links", createHandler)
		} else {
			r.Post("/links", createHandler)
		}
		r.Get("/links/{code}/stats", NewStatsHandler(d.LinkLookup, d.Stats, logger, d.Metrics))
	})

	r.NotFound(func(w http.ResponseWriter, r *http.Request) {
		WriteProblem(w, r, http.StatusNotFound, "not found", "resource not found")
	})
	r.MethodNotAllowed(func(w http.ResponseWriter, r *http.Request) {
		WriteProblem(w, r, http.StatusMethodNotAllowed, "method not allowed", "method not allowed")
	})

	return r
}

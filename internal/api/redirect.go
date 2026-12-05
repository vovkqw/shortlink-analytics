package api

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/vovkqw/shortlink-analytics/internal/events"
	"github.com/vovkqw/shortlink-analytics/internal/link"
)

// RedirectService resolves a short link code.
type RedirectService interface {
	Resolve(ctx context.Context, code string) (link.Link, error)
}

// Publisher publishes a click event without blocking the redirect.
type Publisher interface {
	Publish(ctx context.Context, event events.ClickEvent) bool
}

// NewRedirectHandler returns the public redirect handler.
func NewRedirectHandler(svc RedirectService, publisher Publisher, ipHashKey string, logger *slog.Logger) http.HandlerFunc {
	if logger == nil {
		logger = slog.Default()
	}

	return func(w http.ResponseWriter, r *http.Request) {
		code := chi.URLParam(r, "code")
		found, err := svc.Resolve(r.Context(), code)
		if err != nil {
			if problem, ok := problemFromError(err); ok {
				problem.Instance = r.URL.Path
				writeProblem(w, r, problem)
				return
			}

			logger.ErrorContext(r.Context(), "redirect failed",
				"error", err,
				"request_id", middleware.GetReqID(r.Context()),
			)
			WriteProblem(w, r, http.StatusInternalServerError, "internal error", "internal error")
			return
		}

		if publisher != nil {
			publisher.Publish(r.Context(), events.NewClickEvent(found, r, ipHashKey))
		}

		w.Header().Set("Location", found.TargetURL)
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusFound)
	}
}

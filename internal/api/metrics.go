package api

import (
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/vovkqw/shortlink-analytics/internal/observability"
)

func metricsMiddleware(metrics *observability.HTTPMetrics) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			started := time.Now()
			rw := &responseWriter{ResponseWriter: w}

			next.ServeHTTP(rw, r)

			route := chi.RouteContext(r.Context()).RoutePattern()
			if route == "" {
				route = "unmatched"
			}
			status := rw.status
			if status == 0 {
				status = http.StatusOK
			}
			method := normalizeMethod(r.Method)

			metrics.Observe(method, route, status, time.Since(started))
			if method == http.MethodPost && route == "/api/v1/links" && status == http.StatusCreated {
				metrics.LinkCreated()
			}
		})
	}
}

func normalizeMethod(method string) string {
	switch method {
	case http.MethodGet,
		http.MethodPost,
		http.MethodPut,
		http.MethodPatch,
		http.MethodDelete,
		http.MethodHead,
		http.MethodOptions:
		return method
	default:
		return "OTHER"
	}
}

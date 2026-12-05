package api

import (
	"crypto/subtle"
	"net/http"
)

func authMiddleware(apiKey string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			provided := r.Header.Get("X-API-Key")
			if apiKey == "" || provided == "" ||
				subtle.ConstantTimeCompare([]byte(provided), []byte(apiKey)) != 1 {
				WriteProblem(w, r, http.StatusUnauthorized, "unauthorized", "missing or invalid API key")
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}

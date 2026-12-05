package api

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/vovkqw/shortlink-analytics/internal/link"
)

// Problem is an RFC 7807 error response.
type Problem struct {
	Type     string `json:"type"`
	Title    string `json:"title"`
	Status   int    `json:"status"`
	Detail   string `json:"detail"`
	Instance string `json:"instance"`
}

// problemFromError maps known domain errors to RFC 7807 problems.
func problemFromError(err error) (Problem, bool) {
	switch {
	case errors.Is(err, link.ErrInvalidURL):
		return Problem{
			Type:   "about:blank",
			Status: http.StatusBadRequest,
			Title:  "invalid request",
			Detail: "invalid url",
		}, true
	case errors.Is(err, link.ErrNotFound):
		return Problem{
			Type:   "about:blank",
			Status: http.StatusNotFound,
			Title:  "not found",
			Detail: "link not found",
		}, true
	case errors.Is(err, link.ErrCodeTaken):
		return Problem{
			Type:   "about:blank",
			Status: http.StatusConflict,
			Title:  "conflict",
			Detail: "code already taken",
		}, true
	case errors.Is(err, link.ErrExpired):
		return Problem{
			Type:   "about:blank",
			Status: http.StatusGone,
			Title:  "gone",
			Detail: "link expired",
		}, true
	case errors.Is(err, link.ErrDisabled):
		return Problem{
			Type:   "about:blank",
			Status: http.StatusGone,
			Title:  "gone",
			Detail: "link disabled",
		}, true
	case errors.Is(err, link.ErrUnavailable):
		return Problem{
			Type:   "about:blank",
			Status: http.StatusServiceUnavailable,
			Title:  "service unavailable",
			Detail: "dependency unavailable",
		}, true
	default:
		return Problem{}, false
	}
}

// writeProblem writes a Problem, filling defaults for Type and Instance.
func writeProblem(w http.ResponseWriter, r *http.Request, p Problem) {
	if p.Type == "" {
		p.Type = "about:blank"
	}
	if p.Instance == "" {
		p.Instance = r.URL.Path
	}

	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(p.Status)
	_ = json.NewEncoder(w).Encode(p)
}

// WriteProblem writes an RFC 7807 problem+json response.
func WriteProblem(w http.ResponseWriter, r *http.Request, status int, title, detail string) {
	writeProblem(w, r, Problem{
		Status: status,
		Title:  title,
		Detail: detail,
	})
}

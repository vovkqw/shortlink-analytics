package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/go-chi/chi/v5/middleware"
	"github.com/vovkqw/shortlink-analytics/internal/link"
)

const maxRequestBodyBytes = 1 << 20

var idempotencyKeyPattern = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

// LinkService creates links.
type LinkService interface {
	Create(ctx context.Context, in link.CreateInput) (link.Link, error)
}

// IdempotencyStore stores create-link responses by idempotency key.
type IdempotencyStore interface {
	Begin(ctx context.Context, key string) (acquired bool, storedHash string, storedBody []byte, err error)
	Store(ctx context.Context, key, bodyHash string, body []byte) error
	Delete(ctx context.Context, key string) error
}

// NewCreateLinkHandler returns the handler for POST /api/v1/links.
func NewCreateLinkHandler(svc LinkService, idem IdempotencyStore, publicBaseURL string, logger *slog.Logger) http.HandlerFunc {
	if logger == nil {
		logger = slog.Default()
	}
	publicBaseURL = strings.TrimRight(publicBaseURL, "/")

	return func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)

		body, err := io.ReadAll(r.Body)
		if err != nil {
			writeInvalidBody(w, r, err)
			return
		}

		var req CreateLinkRequest
		if err := json.Unmarshal(body, &req); err != nil {
			writeInvalidBody(w, r, err)
			return
		}

		if err := ValidateCreateLink(req); err != nil {
			WriteProblem(w, r, http.StatusBadRequest, "invalid request", err.Error())
			return
		}

		idempotencyKey := r.Header.Get("Idempotency-Key")
		if idempotencyKey != "" && !validIdempotencyKey(idempotencyKey) {
			WriteProblem(w, r, http.StatusBadRequest, "invalid request", "invalid idempotency key")
			return
		}
		if idempotencyKey != "" {
			w.Header().Set("Idempotency-Key", idempotencyKey)
		}

		var bodyHash string
		if idempotencyKey != "" {
			sum := sha256.Sum256(body)
			bodyHash = hex.EncodeToString(sum[:])
		}

		locked := false
		if idempotencyKey != "" && idem != nil {
			acquired, storedHash, storedBody, beginErr := idem.Begin(r.Context(), idempotencyKey)
			switch {
			case beginErr != nil:
				logger.ErrorContext(r.Context(), "idempotency begin failed",
					"error", beginErr,
					"request_id", middleware.GetReqID(r.Context()),
				)
			case !acquired && storedBody != nil:
				if storedHash != bodyHash {
					WriteProblem(w, r, http.StatusUnprocessableEntity, "unprocessable content",
						"idempotency key reused with different body")
					return
				}
				writeCreateResponse(w, r, logger, http.StatusOK, storedBody)
				return
			case !acquired:
				WriteProblem(w, r, http.StatusConflict, "conflict", "idempotency key in progress")
				return
			default:
				locked = true
			}
		}

		created, err := svc.Create(r.Context(), link.CreateInput{
			URL:        req.URL,
			ExpiresAt:  req.ExpiresAt,
			CustomCode: req.CustomCode,
		})
		if err != nil {
			deleteIdempotencyLock(r, logger, idem, idempotencyKey, locked)
			if problem, ok := problemFromError(err); ok {
				problem.Instance = r.URL.Path
				writeProblem(w, r, problem)
				return
			}

			logger.ErrorContext(r.Context(), "create link failed",
				"error", err,
				"request_id", middleware.GetReqID(r.Context()),
			)
			WriteProblem(w, r, http.StatusInternalServerError, "internal error", "internal error")
			return
		}

		response := CreateLinkResponse{
			Code:      created.Code,
			ShortURL:  publicBaseURL + "/r/" + created.Code,
			TargetURL: created.TargetURL,
			CreatedAt: created.CreatedAt.UTC(),
			ExpiresAt: timePtrUTC(created.ExpiresAt),
		}
		responseBody, err := json.Marshal(response)
		if err != nil {
			deleteIdempotencyLock(r, logger, idem, idempotencyKey, locked)
			logger.ErrorContext(r.Context(), "marshal create link response failed", "error", err)
			WriteProblem(w, r, http.StatusInternalServerError, "internal error", "internal error")
			return
		}

		if locked {
			if err := idem.Store(r.Context(), idempotencyKey, bodyHash, responseBody); err != nil {
				logger.ErrorContext(r.Context(), "idempotency store failed",
					"error", err,
					"request_id", middleware.GetReqID(r.Context()),
				)
			}
			deleteIdempotencyLock(r, logger, idem, idempotencyKey, true)
		}

		writeCreateResponse(w, r, logger, http.StatusCreated, responseBody)
	}
}

func validIdempotencyKey(key string) bool {
	return len(key) >= 8 && len(key) <= 64 && idempotencyKeyPattern.MatchString(key)
}

func deleteIdempotencyLock(r *http.Request, logger *slog.Logger, idem IdempotencyStore, key string, locked bool) {
	if !locked || idem == nil {
		return
	}
	if err := idem.Delete(r.Context(), key); err != nil {
		logger.ErrorContext(r.Context(), "idempotency delete failed",
			"error", err,
			"request_id", middleware.GetReqID(r.Context()),
		)
	}
}

func writeCreateResponse(w http.ResponseWriter, r *http.Request, logger *slog.Logger, status int, body []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	//nolint:gosec // body is a validated JSON create-link response
	if _, err := w.Write(body); err != nil {
		logger.ErrorContext(r.Context(), "write create link response failed", "error", err)
	}
}

func timePtrUTC(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	utc := t.UTC()
	return &utc
}

func writeInvalidBody(w http.ResponseWriter, r *http.Request, err error) {
	detail := "invalid JSON body"
	var maxBytesErr *http.MaxBytesError
	if errors.As(err, &maxBytesErr) {
		detail = "request body too large"
	}
	WriteProblem(w, r, http.StatusBadRequest, "invalid request", detail)
}

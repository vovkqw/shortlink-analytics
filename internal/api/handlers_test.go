package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vovkqw/shortlink-analytics/internal/link"
)

type fakeLinkService struct {
	mu       sync.Mutex
	calls    int
	inputs   []link.CreateInput
	createFn func(context.Context, link.CreateInput) (link.Link, error)
}

func (f *fakeLinkService) Create(ctx context.Context, in link.CreateInput) (link.Link, error) {
	f.mu.Lock()
	f.calls++
	f.inputs = append(f.inputs, in)
	createFn := f.createFn
	f.mu.Unlock()

	if createFn == nil {
		return link.Link{}, errors.New("fake create function is not set")
	}
	return createFn(ctx, in)
}

type fakeIdemResponse struct {
	hash string
	body []byte
}

type fakeIdem struct {
	mu          sync.Mutex
	responses   map[string]fakeIdemResponse
	locks       map[string]bool
	beginErr    error
	storeErr    error
	deleteErr   error
	beginCalls  int
	storeCalls  int
	deleteCalls int
}

func newFakeIdem() *fakeIdem {
	return &fakeIdem{
		responses: make(map[string]fakeIdemResponse),
		locks:     make(map[string]bool),
	}
}

func (f *fakeIdem) Begin(_ context.Context, key string) (bool, string, []byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.beginCalls++
	if f.beginErr != nil {
		return false, "", nil, f.beginErr
	}
	if stored, ok := f.responses[key]; ok {
		return false, stored.hash, append([]byte(nil), stored.body...), nil
	}
	if f.locks[key] {
		return false, "", nil, nil
	}
	f.locks[key] = true
	return true, "", nil, nil
}

func (f *fakeIdem) Store(_ context.Context, key, bodyHash string, body []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.storeCalls++
	if f.storeErr != nil {
		return f.storeErr
	}
	f.responses[key] = fakeIdemResponse{hash: bodyHash, body: append([]byte(nil), body...)}
	return nil
}

func (f *fakeIdem) Delete(_ context.Context, key string) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.deleteCalls++
	if f.deleteErr != nil {
		return f.deleteErr
	}
	delete(f.locks, key)
	return nil
}

func (f *fakeIdem) lockExists(key string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.locks[key]
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func serveCreate(t *testing.T, svc LinkService, baseURL, body string) *httptest.ResponseRecorder {
	t.Helper()
	return serveCreateWithIdem(t, svc, newFakeIdem(), baseURL, body, "")
}

func serveCreateWithIdem(t *testing.T, svc LinkService, idem IdempotencyStore, baseURL, body, key string) *httptest.ResponseRecorder {
	t.Helper()

	handler := NewCreateLinkHandler(svc, idem, baseURL, discardLogger())
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/v1/links", strings.NewReader(body))
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)
	return rr
}

func decodeProblem(t *testing.T, rr *httptest.ResponseRecorder) Problem {
	t.Helper()

	var problem Problem
	if err := json.Unmarshal(rr.Body.Bytes(), &problem); err != nil {
		t.Fatalf("decode problem: %v; body = %q", err, rr.Body.String())
	}
	return problem
}

func successfulService() *fakeLinkService {
	createdAt := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	return &fakeLinkService{
		createFn: func(_ context.Context, in link.CreateInput) (link.Link, error) {
			return link.Link{
				ID:        1,
				Code:      "Code123",
				TargetURL: in.URL,
				CreatedAt: createdAt,
				ExpiresAt: in.ExpiresAt,
			}, nil
		},
	}
}

func TestCreateLinkHandlerSuccess(t *testing.T) {
	createdAt := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	expiresAt := time.Now().UTC().Add(24 * time.Hour).Truncate(time.Second)
	body := fmt.Sprintf(
		`{"url":"https://example.com/path","expires_at":%q,"custom_code":"Abc1234"}`,
		expiresAt.Format(time.RFC3339),
	)

	svc := &fakeLinkService{
		createFn: func(_ context.Context, in link.CreateInput) (link.Link, error) {
			return link.Link{
				ID:        42,
				Code:      "Abc1234",
				TargetURL: in.URL,
				CreatedAt: createdAt,
				ExpiresAt: in.ExpiresAt,
			}, nil
		},
	}

	rr := serveCreate(t, svc, "http://localhost:8080", body)

	if rr.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201; body = %q", rr.Code, rr.Body.String())
	}
	if got := rr.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", got)
	}

	var response CreateLinkResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode response: %v; body = %q", err, rr.Body.String())
	}
	if response.Code != "Abc1234" {
		t.Fatalf("code = %q, want Abc1234", response.Code)
	}
	if response.ShortURL != "http://localhost:8080/r/Abc1234" {
		t.Fatalf("short_url = %q", response.ShortURL)
	}
	if response.TargetURL != "https://example.com/path" {
		t.Fatalf("target_url = %q", response.TargetURL)
	}
	if !response.CreatedAt.Equal(createdAt) {
		t.Fatalf("created_at = %v, want %v", response.CreatedAt, createdAt)
	}
	if response.ExpiresAt == nil || !response.ExpiresAt.Equal(expiresAt) {
		t.Fatalf("expires_at = %v, want %v", response.ExpiresAt, expiresAt)
	}

	if svc.calls != 1 {
		t.Fatalf("service calls = %d, want 1", svc.calls)
	}
	input := svc.inputs[0]
	if input.URL != "https://example.com/path" {
		t.Fatalf("service input URL = %q", input.URL)
	}
	if input.CustomCode != "Abc1234" {
		t.Fatalf("service input CustomCode = %q", input.CustomCode)
	}
	if input.ExpiresAt == nil || !input.ExpiresAt.Equal(expiresAt) {
		t.Fatalf("service input ExpiresAt = %v, want %v", input.ExpiresAt, expiresAt)
	}
}

func TestCreateLinkHandlerInvalidJSON(t *testing.T) {
	svc := successfulService()
	rr := serveCreate(t, svc, "http://localhost:8080", `{"url":`)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rr.Code)
	}
	if got := rr.Header().Get("Content-Type"); got != "application/problem+json" {
		t.Fatalf("Content-Type = %q, want application/problem+json", got)
	}
	problem := decodeProblem(t, rr)
	if problem.Type != "about:blank" {
		t.Fatalf("problem.type = %q, want about:blank", problem.Type)
	}
	if problem.Status != http.StatusBadRequest {
		t.Fatalf("problem.status = %d, want 400", problem.Status)
	}
	if problem.Detail == "" {
		t.Fatal("problem.detail is empty")
	}
	if problem.Instance != "/api/v1/links" {
		t.Fatalf("problem.instance = %q, want /api/v1/links", problem.Instance)
	}
	if svc.calls != 0 {
		t.Fatalf("service calls = %d, want 0", svc.calls)
	}
}

func TestCreateLinkHandlerEmptyURL(t *testing.T) {
	for _, body := range []string{`{}`, `{"url":""}`} {
		t.Run(body, func(t *testing.T) {
			svc := successfulService()
			rr := serveCreate(t, svc, "http://localhost:8080", body)

			if rr.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400", rr.Code)
			}
			if got := rr.Header().Get("Content-Type"); got != "application/problem+json" {
				t.Fatalf("Content-Type = %q, want application/problem+json", got)
			}
			problem := decodeProblem(t, rr)
			if problem.Detail != "url is required" {
				t.Fatalf("problem.detail = %q, want url is required", problem.Detail)
			}
			if svc.calls != 0 {
				t.Fatalf("service calls = %d, want 0", svc.calls)
			}
		})
	}
}

func TestCreateLinkHandlerServiceErrors(t *testing.T) {
	tests := []struct {
		name       string
		err        error
		wantStatus int
		wantTitle  string
		wantDetail string
	}{
		{
			name:       "invalid url",
			err:        fmt.Errorf("service: %w", link.ErrInvalidURL),
			wantStatus: http.StatusBadRequest,
			wantTitle:  "invalid request",
			wantDetail: "invalid url",
		},
		{
			name:       "not found",
			err:        fmt.Errorf("service: %w", link.ErrNotFound),
			wantStatus: http.StatusNotFound,
			wantTitle:  "not found",
			wantDetail: "link not found",
		},
		{
			name:       "code taken",
			err:        fmt.Errorf("service: %w", link.ErrCodeTaken),
			wantStatus: http.StatusConflict,
			wantTitle:  "conflict",
			wantDetail: "code already taken",
		},
		{
			name:       "expired",
			err:        fmt.Errorf("service: %w", link.ErrExpired),
			wantStatus: http.StatusGone,
			wantTitle:  "gone",
			wantDetail: "link expired",
		},
		{
			name:       "disabled",
			err:        fmt.Errorf("service: %w", link.ErrDisabled),
			wantStatus: http.StatusGone,
			wantTitle:  "gone",
			wantDetail: "link disabled",
		},
		{
			name:       "unavailable",
			err:        fmt.Errorf("connect postgres password=super-secret: %w", link.ErrUnavailable),
			wantStatus: http.StatusServiceUnavailable,
			wantTitle:  "service unavailable",
			wantDetail: "dependency unavailable",
		},
		{
			name:       "generic error",
			err:        errors.New("secret database detail"),
			wantStatus: http.StatusInternalServerError,
			wantTitle:  "internal error",
			wantDetail: "internal error",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := &fakeLinkService{
				createFn: func(context.Context, link.CreateInput) (link.Link, error) {
					return link.Link{}, tt.err
				},
			}
			rr := serveCreate(t, svc, "http://localhost:8080", `{"url":"https://example.com/error"}`)

			if rr.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d", rr.Code, tt.wantStatus)
			}
			if got := rr.Header().Get("Content-Type"); got != "application/problem+json" {
				t.Fatalf("Content-Type = %q, want application/problem+json", got)
			}

			problem := decodeProblem(t, rr)
			if problem.Type != "about:blank" {
				t.Fatalf("problem.type = %q, want about:blank", problem.Type)
			}
			if problem.Status != tt.wantStatus {
				t.Fatalf("problem.status = %d, want %d", problem.Status, tt.wantStatus)
			}
			if problem.Title != tt.wantTitle {
				t.Fatalf("problem.title = %q, want %q", problem.Title, tt.wantTitle)
			}
			if problem.Detail != tt.wantDetail {
				t.Fatalf("problem.detail = %q, want %q", problem.Detail, tt.wantDetail)
			}
			if problem.Instance != "/api/v1/links" {
				t.Fatalf("problem.instance = %q, want /api/v1/links", problem.Instance)
			}
			if tt.wantStatus == http.StatusInternalServerError && strings.Contains(rr.Body.String(), tt.err.Error()) {
				t.Fatalf("response leaks internal error %q: %s", tt.err, rr.Body.String())
			}
			if tt.wantStatus == http.StatusServiceUnavailable && strings.Contains(rr.Body.String(), "super-secret") {
				t.Fatalf("response leaks internal error: %s", rr.Body.String())
			}
		})
	}
}

func TestCreateLinkHandlerValidation(t *testing.T) {
	tests := []struct {
		name           string
		body           string
		wantDetailPart string
	}{
		{
			name:           "unsupported scheme",
			body:           `{"url":"ftp://example.com"}`,
			wantDetailPart: "scheme",
		},
		{
			name:           "expires in past",
			body:           `{"url":"https://example.com/path","expires_at":"2000-01-01T00:00:00Z"}`,
			wantDetailPart: "expires_at",
		},
		{
			name:           "invalid custom code",
			body:           `{"url":"https://example.com/path","custom_code":"bad-code"}`,
			wantDetailPart: "custom_code",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := successfulService()
			rr := serveCreate(t, svc, "http://localhost:8080", tt.body)

			if rr.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body = %q", rr.Code, rr.Body.String())
			}
			if got := rr.Header().Get("Content-Type"); got != "application/problem+json" {
				t.Fatalf("Content-Type = %q, want application/problem+json", got)
			}

			problem := decodeProblem(t, rr)
			if problem.Type != "about:blank" || problem.Status != http.StatusBadRequest {
				t.Fatalf("problem = %+v, want 400 about:blank", problem)
			}
			if problem.Instance != "/api/v1/links" {
				t.Fatalf("problem.instance = %q, want /api/v1/links", problem.Instance)
			}
			if !strings.Contains(problem.Detail, tt.wantDetailPart) {
				t.Fatalf("problem.detail = %q, want it to contain %q", problem.Detail, tt.wantDetailPart)
			}
			if svc.calls != 0 {
				t.Fatalf("service calls = %d, want 0", svc.calls)
			}
		})
	}
}

func TestCreateLinkHandlerValidCustomCode(t *testing.T) {
	createdAt := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	svc := &fakeLinkService{
		createFn: func(_ context.Context, in link.CreateInput) (link.Link, error) {
			return link.Link{
				ID:        1,
				Code:      in.CustomCode,
				TargetURL: in.URL,
				CreatedAt: createdAt,
			}, nil
		},
	}

	rr := serveCreate(t, svc, "http://localhost:8080",
		`{"url":"https://example.com/custom","custom_code":"Abc12"}`)

	if rr.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201; body = %q", rr.Code, rr.Body.String())
	}
	if svc.calls != 1 {
		t.Fatalf("service calls = %d, want 1", svc.calls)
	}
	if svc.inputs[0].CustomCode != "Abc12" {
		t.Fatalf("service input CustomCode = %q, want Abc12", svc.inputs[0].CustomCode)
	}

	var response CreateLinkResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if response.Code != "Abc12" {
		t.Fatalf("response.code = %q, want Abc12", response.Code)
	}
}

func TestCreateLinkHandlerGenericErrorLogsWithoutRequestData(t *testing.T) {
	svc := &fakeLinkService{
		createFn: func(context.Context, link.CreateInput) (link.Link, error) {
			return link.Link{}, errors.New("database unavailable")
		},
	}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	handler := NewCreateLinkHandler(svc, newFakeIdem(), "http://localhost:8080", logger)

	const body = `{"url":"https://example.com/private?token=secret"}`
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/v1/links", strings.NewReader(body))
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rr.Code)
	}
	logged := logBuf.String()
	if !strings.Contains(logged, "create link failed") {
		t.Fatalf("log does not contain error message: %q", logged)
	}
	if strings.Contains(logged, "example.com/private") || strings.Contains(logged, body) {
		t.Fatalf("log contains request data: %q", logged)
	}
}

func TestCreateLinkHandlerAllowsUnknownFields(t *testing.T) {
	svc := successfulService()
	rr := serveCreate(t, svc, "http://localhost:8080",
		`{"url":"https://example.com/path","future_field":{"nested":true}}`)

	if rr.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201; body = %q", rr.Code, rr.Body.String())
	}
	if svc.calls != 1 {
		t.Fatalf("service calls = %d, want 1", svc.calls)
	}
}

func TestCreateLinkHandlerShortURLTrimsBaseSlash(t *testing.T) {
	bases := []string{
		"http://localhost:8080",
		"http://localhost:8080/",
		"http://localhost:8080///",
	}

	for _, base := range bases {
		t.Run(base, func(t *testing.T) {
			svc := successfulService()
			rr := serveCreate(t, svc, base, `{"url":"https://example.com/path"}`)

			if rr.Code != http.StatusCreated {
				t.Fatalf("status = %d, want 201", rr.Code)
			}

			var response CreateLinkResponse
			if err := json.Unmarshal(rr.Body.Bytes(), &response); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if response.ShortURL != "http://localhost:8080/r/Code123" {
				t.Fatalf("short_url = %q", response.ShortURL)
			}
		})
	}
}

func TestCreateLinkHandlerRejectsOversizedBody(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{
			name: "oversized field",
			body: `{"url":"https://example.com/path","padding":"` + strings.Repeat("a", maxRequestBodyBytes) + `"}`,
		},
		{
			name: "oversized trailing data",
			body: `{"url":"https://example.com/path"}` + strings.Repeat(" ", maxRequestBodyBytes),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := successfulService()
			rr := serveCreate(t, svc, "http://localhost:8080", tt.body)

			if rr.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400", rr.Code)
			}
			if got := rr.Header().Get("Content-Type"); got != "application/problem+json" {
				t.Fatalf("Content-Type = %q, want application/problem+json", got)
			}
			problem := decodeProblem(t, rr)
			if problem.Detail != "request body too large" {
				t.Fatalf("problem.detail = %q, want request body too large", problem.Detail)
			}
			if svc.calls != 0 {
				t.Fatalf("service calls = %d, want 0", svc.calls)
			}
		})
	}
}

func TestCreateLinkHandlerRejectsTrailingJSONData(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{
			name: "garbage after document",
			body: `{"url":"https://example.com/x"}garbage`,
		},
		{
			name: "second JSON document",
			body: `{"url":"https://example.com/x"}{"url":"https://example.com/y"}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := successfulService()
			rr := serveCreate(t, svc, "http://localhost:8080", tt.body)

			if rr.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body = %q", rr.Code, rr.Body.String())
			}
			if got := rr.Header().Get("Content-Type"); got != "application/problem+json" {
				t.Fatalf("Content-Type = %q, want application/problem+json", got)
			}
			problem := decodeProblem(t, rr)
			if problem.Status != http.StatusBadRequest {
				t.Fatalf("problem.status = %d, want 400", problem.Status)
			}
			if problem.Detail == "" {
				t.Fatal("problem.detail is empty")
			}
			if svc.calls != 0 {
				t.Fatalf("service calls = %d, want 0", svc.calls)
			}
		})
	}
}

func TestCreateLinkHandlerAllowsTrailingWhitespace(t *testing.T) {
	svc := successfulService()
	rr := serveCreate(t, svc, "http://localhost:8080", `{"url":"https://example.com/x"}   `+"\n\t ")

	if rr.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201; body = %q", rr.Code, rr.Body.String())
	}
	if svc.calls != 1 {
		t.Fatalf("service calls = %d, want 1", svc.calls)
	}
}

func TestCreateLinkHandlerNormalizesTimesToUTC(t *testing.T) {
	msk := time.FixedZone("MSK", 3*3600)
	createdAt := time.Date(2026, 12, 6, 15, 30, 0, 0, msk)
	expiresAt := createdAt.Add(2 * time.Hour)

	svc := &fakeLinkService{
		createFn: func(_ context.Context, in link.CreateInput) (link.Link, error) {
			return link.Link{
				ID:        1,
				Code:      "Code123",
				TargetURL: in.URL,
				CreatedAt: createdAt,
				ExpiresAt: &expiresAt,
			}, nil
		},
	}

	rr := serveCreate(t, svc, "http://localhost:8080", `{"url":"https://example.com/path"}`)
	if rr.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201; body = %q", rr.Code, rr.Body.String())
	}

	body := rr.Body.String()
	if strings.Contains(body, "+03:00") {
		t.Fatalf("response contains local offset: %s", body)
	}
	if !strings.Contains(body, `"created_at":"2026-12-06T12:30:00Z"`) {
		t.Fatalf("created_at is not UTC: %s", body)
	}
	if !strings.Contains(body, `"expires_at":"2026-12-06T14:30:00Z"`) {
		t.Fatalf("expires_at is not UTC: %s", body)
	}

	var response CreateLinkResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if response.CreatedAt.Location() != time.UTC {
		t.Fatalf("created_at location = %v, want UTC", response.CreatedAt.Location())
	}
	if response.ExpiresAt == nil {
		t.Fatal("expires_at = nil, want UTC time")
	}
	if response.ExpiresAt.Location() != time.UTC {
		t.Fatalf("expires_at location = %v, want UTC", response.ExpiresAt.Location())
	}
	if !response.CreatedAt.Equal(createdAt) {
		t.Fatalf("created_at = %v, want instant %v", response.CreatedAt, createdAt)
	}
	if !response.ExpiresAt.Equal(expiresAt) {
		t.Fatalf("expires_at = %v, want instant %v", response.ExpiresAt, expiresAt)
	}
	if createdAt.Location() != msk {
		t.Fatalf("source CreatedAt location was mutated: %v", createdAt.Location())
	}
	if expiresAt.Location() != msk {
		t.Fatalf("source ExpiresAt location was mutated: %v", expiresAt.Location())
	}
}

func TestCreateLinkHandlerIdempotencyReplay(t *testing.T) {
	const (
		key  = "request-123"
		body = `{"url":"https://example.com/idem"}`
	)
	idem := newFakeIdem()
	svc := successfulService()

	first := serveCreateWithIdem(t, svc, idem, "http://localhost:8080", body, key)
	second := serveCreateWithIdem(t, svc, idem, "http://localhost:8080", body, key)

	if first.Code != http.StatusCreated {
		t.Fatalf("first status = %d, want 201; body = %q", first.Code, first.Body.String())
	}
	if second.Code != http.StatusOK {
		t.Fatalf("second status = %d, want 200; body = %q", second.Code, second.Body.String())
	}
	if got := first.Header().Get("Idempotency-Key"); got != key {
		t.Fatalf("first Idempotency-Key = %q, want %q", got, key)
	}
	if got := second.Header().Get("Idempotency-Key"); got != key {
		t.Fatalf("second Idempotency-Key = %q, want %q", got, key)
	}
	if first.Body.String() != second.Body.String() {
		t.Fatalf("replay body = %q, want %q", second.Body.String(), first.Body.String())
	}
	if svc.calls != 1 {
		t.Fatalf("service calls = %d, want 1", svc.calls)
	}
	if idem.storeCalls != 1 || idem.deleteCalls != 1 {
		t.Fatalf("idem stores/deletes = %d/%d, want 1/1", idem.storeCalls, idem.deleteCalls)
	}
	if idem.lockExists(key) {
		t.Fatal("idempotency lock still exists after replay")
	}
}

func TestCreateLinkHandlerIdempotencyDifferentBody(t *testing.T) {
	const key = "request-different"
	idem := newFakeIdem()
	svc := successfulService()

	first := serveCreateWithIdem(t, svc, idem, "http://localhost:8080",
		`{"url":"https://example.com/first"}`, key)
	second := serveCreateWithIdem(t, svc, idem, "http://localhost:8080",
		`{"url":"https://example.com/second"}`, key)

	if first.Code != http.StatusCreated {
		t.Fatalf("first status = %d, want 201", first.Code)
	}
	if second.Code != http.StatusUnprocessableEntity {
		t.Fatalf("second status = %d, want 422; body = %q", second.Code, second.Body.String())
	}
	problem := decodeProblem(t, second)
	if problem.Detail != "idempotency key reused with different body" {
		t.Fatalf("problem.detail = %q", problem.Detail)
	}
	if svc.calls != 1 {
		t.Fatalf("service calls = %d, want 1", svc.calls)
	}
}

func TestCreateLinkHandlerIdempotencyRawBodyHash(t *testing.T) {
	const key = "request-raw-hash"
	idem := newFakeIdem()
	svc := successfulService()

	first := serveCreateWithIdem(t, svc, idem, "http://localhost:8080",
		`{"url":"https://example.com/hash"}`, key)
	second := serveCreateWithIdem(t, svc, idem, "http://localhost:8080",
		`{ "url" : "https://example.com/hash" }`, key)

	if first.Code != http.StatusCreated {
		t.Fatalf("first status = %d, want 201", first.Code)
	}
	if second.Code != http.StatusUnprocessableEntity {
		t.Fatalf("second status = %d, want 422; body = %q", second.Code, second.Body.String())
	}
	if svc.calls != 1 {
		t.Fatalf("service calls = %d, want 1", svc.calls)
	}
}

func TestCreateLinkHandlerIdempotencyInProgress(t *testing.T) {
	const (
		key  = "request-progress"
		body = `{"url":"https://example.com/progress"}`
	)
	idem := newFakeIdem()
	svc := successfulService()
	if acquired, _, _, err := idem.Begin(context.Background(), key); err != nil || !acquired {
		t.Fatalf("setup Begin() = %v/%v, want acquired", acquired, err)
	}

	rr := serveCreateWithIdem(t, svc, idem, "http://localhost:8080", body, key)

	if rr.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409; body = %q", rr.Code, rr.Body.String())
	}
	problem := decodeProblem(t, rr)
	if problem.Detail != "idempotency key in progress" {
		t.Fatalf("problem.detail = %q", problem.Detail)
	}
	if svc.calls != 0 {
		t.Fatalf("service calls = %d, want 0", svc.calls)
	}
}

func TestCreateLinkHandlerIdempotencyCreateErrorCleansLock(t *testing.T) {
	const key = "request-error"
	idem := newFakeIdem()
	svc := &fakeLinkService{
		createFn: func(context.Context, link.CreateInput) (link.Link, error) {
			return link.Link{}, link.ErrCodeTaken
		},
	}

	rr := serveCreateWithIdem(t, svc, idem, "http://localhost:8080",
		`{"url":"https://example.com/error","custom_code":"Taken1"}`, key)

	if rr.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409; body = %q", rr.Code, rr.Body.String())
	}
	if svc.calls != 1 {
		t.Fatalf("service calls = %d, want 1", svc.calls)
	}
	if idem.lockExists(key) {
		t.Fatal("idempotency lock still exists after create error")
	}
	if idem.deleteCalls != 1 {
		t.Fatalf("idem delete calls = %d, want 1", idem.deleteCalls)
	}
	if idem.storeCalls != 0 {
		t.Fatalf("idem store calls = %d, want 0", idem.storeCalls)
	}
}

func TestCreateLinkHandlerInvalidIdempotencyKeys(t *testing.T) {
	tests := []string{
		"short",
		strings.Repeat("a", 65),
		"has space",
		"ключик-1",
	}
	for _, key := range tests {
		t.Run(key, func(t *testing.T) {
			idem := newFakeIdem()
			svc := successfulService()
			rr := serveCreateWithIdem(t, svc, idem, "http://localhost:8080",
				`{"url":"https://example.com/path"}`, key)

			if rr.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body = %q", rr.Code, rr.Body.String())
			}
			if svc.calls != 0 {
				t.Fatalf("service calls = %d, want 0", svc.calls)
			}
			if idem.beginCalls != 0 {
				t.Fatalf("idem begin calls = %d, want 0", idem.beginCalls)
			}
		})
	}
}

func TestCreateLinkHandlerIdempotencyBeginFailOpen(t *testing.T) {
	const key = "request-redis-down"
	idem := newFakeIdem()
	idem.beginErr = errors.New("redis unavailable")
	svc := successfulService()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	handler := NewCreateLinkHandler(svc, idem, "http://localhost:8080", logger)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/v1/links",
		strings.NewReader(`{"url":"https://example.com/fail-open"}`))
	req.Header.Set("Idempotency-Key", key)
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201; body = %q", rr.Code, rr.Body.String())
	}
	if got := rr.Header().Get("Idempotency-Key"); got != key {
		t.Fatalf("Idempotency-Key = %q, want %q", got, key)
	}
	if svc.calls != 1 {
		t.Fatalf("service calls = %d, want 1", svc.calls)
	}
	if idem.storeCalls != 0 || idem.deleteCalls != 0 {
		t.Fatalf("idem stores/deletes = %d/%d, want 0/0", idem.storeCalls, idem.deleteCalls)
	}
	if !strings.Contains(logBuf.String(), "idempotency begin failed") {
		t.Fatalf("log does not contain begin failure: %q", logBuf.String())
	}
}

func TestCreateLinkHandlerIdempotencyStoreErrorStillCreated(t *testing.T) {
	const key = "request-store-error"
	idem := newFakeIdem()
	idem.storeErr = errors.New("redis unavailable")
	svc := successfulService()

	rr := serveCreateWithIdem(t, svc, idem, "http://localhost:8080",
		`{"url":"https://example.com/store-error"}`, key)

	if rr.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201; body = %q", rr.Code, rr.Body.String())
	}
	if svc.calls != 1 {
		t.Fatalf("service calls = %d, want 1", svc.calls)
	}
	if idem.lockExists(key) {
		t.Fatal("idempotency lock still exists after store error")
	}
	if idem.deleteCalls != 1 {
		t.Fatalf("idem delete calls = %d, want 1", idem.deleteCalls)
	}
}

func TestCreateLinkHandlerIdempotencyParallel(t *testing.T) {
	const (
		key  = "request-parallel"
		body = `{"url":"https://example.com/parallel"}`
	)
	idem := newFakeIdem()
	createdAt := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	svc := &fakeLinkService{
		createFn: func(_ context.Context, in link.CreateInput) (link.Link, error) {
			time.Sleep(25 * time.Millisecond)
			return link.Link{Code: "Code123", TargetURL: in.URL, CreatedAt: createdAt}, nil
		},
	}

	start := make(chan struct{})
	results := make([]*httptest.ResponseRecorder, 2)
	var wg sync.WaitGroup
	for i := range results {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			<-start
			results[index] = serveCreateWithIdem(t, svc, idem, "http://localhost:8080", body, key)
		}(i)
	}
	close(start)
	wg.Wait()

	if svc.calls != 1 {
		t.Fatalf("service calls = %d, want 1", svc.calls)
	}
	created, replayed, conflict := 0, 0, 0
	for _, rr := range results {
		switch rr.Code {
		case http.StatusCreated:
			created++
		case http.StatusOK:
			replayed++
		case http.StatusConflict:
			conflict++
		default:
			t.Fatalf("unexpected status = %d; body = %q", rr.Code, rr.Body.String())
		}
		if got := rr.Header().Get("Idempotency-Key"); got != key {
			t.Fatalf("Idempotency-Key = %q, want %q", got, key)
		}
	}
	if created != 1 || replayed+conflict != 1 {
		t.Fatalf("statuses = 201:%d 200:%d 409:%d, want one 201 and one 200/409", created, replayed, conflict)
	}
	if idem.lockExists(key) {
		t.Fatal("idempotency lock still exists after parallel requests")
	}
}

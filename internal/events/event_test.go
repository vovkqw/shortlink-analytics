package events

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/vovkqw/shortlink-analytics/internal/link"
)

func sampleClickEvent() ClickEvent {
	return ClickEvent{
		SchemaVersion: SchemaVersion,
		EventID:       uuid.MustParse("123e4567-e89b-12d3-a456-426614174000"),
		Code:          "abc123",
		ClickedAt:     time.Date(2026, 12, 7, 10, 0, 0, 123_000_000, time.UTC),
		IPHash:        "ip-hash",
		UserAgent:     "Mozilla/5.0",
		Referer:       "https://example.com",
		Device:        "desktop",
	}
}

func TestClickEventJSONContract(t *testing.T) {
	event := sampleClickEvent()

	raw, err := json.Marshal(event)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}

	wantKeys := []string{
		"schema_version",
		"event_id",
		"code",
		"clicked_at",
		"ip_hash",
		"user_agent",
		"referer",
		"device",
	}
	if len(fields) != len(wantKeys) {
		t.Fatalf("JSON has %d keys, want %d: %s", len(fields), len(wantKeys), raw)
	}
	for _, key := range wantKeys {
		if _, ok := fields[key]; !ok {
			t.Fatalf("JSON does not contain %q: %s", key, raw)
		}
	}
	if _, ok := fields["link_code"]; ok {
		t.Fatalf("JSON contains link_code: %s", raw)
	}

	if got := fields["schema_version"]; got != float64(SchemaVersion) {
		t.Fatalf("schema_version = %v, want %d", got, SchemaVersion)
	}
	if got := fields["event_id"]; got != event.EventID.String() {
		t.Fatalf("event_id = %v, want %s", got, event.EventID)
	}
	if got := fields["code"]; got != event.Code {
		t.Fatalf("code = %v, want %s", got, event.Code)
	}
	if got := fields["clicked_at"]; got != "2026-12-07T10:00:00.123Z" {
		t.Fatalf("clicked_at = %v, want 2026-12-07T10:00:00.123Z", got)
	}
	if got := fields["ip_hash"]; got != event.IPHash {
		t.Fatalf("ip_hash = %v, want %s", got, event.IPHash)
	}
	if got := fields["user_agent"]; got != event.UserAgent {
		t.Fatalf("user_agent = %v, want %s", got, event.UserAgent)
	}
	if got := fields["referer"]; got != event.Referer {
		t.Fatalf("referer = %v, want %s", got, event.Referer)
	}
	if got := fields["device"]; got != event.Device {
		t.Fatalf("device = %v, want %s", got, event.Device)
	}
}

func TestNewClickEvent(t *testing.T) {
	const (
		key        = "test-ip-hash-key"
		remoteIP   = "203.0.113.7"
		remoteAddr = remoteIP + ":54321"
	)

	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "https://example.com/path", nil)
	r.RemoteAddr = remoteAddr
	r.Header.Set("User-Agent", strings.Repeat("u", 600))
	r.Header.Set("Referer", strings.Repeat("r", 3000))

	event := NewClickEvent(link.Link{Code: "abc123"}, r, key)

	mac := hmac.New(sha256.New, []byte(key))
	_, _ = mac.Write([]byte(remoteIP))
	wantHash := hex.EncodeToString(mac.Sum(nil))
	if event.IPHash != wantHash {
		t.Fatalf("IPHash = %q, want %q", event.IPHash, wantHash)
	}
	if len(event.IPHash) != 64 {
		t.Fatalf("len(IPHash) = %d, want 64", len(event.IPHash))
	}
	if got, want := len(event.UserAgent), 512; got != want {
		t.Fatalf("len(UserAgent) = %d, want %d", got, want)
	}
	if got, want := len(event.Referer), 2048; got != want {
		t.Fatalf("len(Referer) = %d, want %d", got, want)
	}
	if event.SchemaVersion != SchemaVersion {
		t.Fatalf("SchemaVersion = %d, want %d", event.SchemaVersion, SchemaVersion)
	}
	if event.EventID == uuid.Nil {
		t.Fatal("EventID is nil")
	}
	if event.Code != "abc123" {
		t.Fatalf("Code = %q, want abc123", event.Code)
	}
	if event.ClickedAt.Location() != time.UTC {
		t.Fatalf("ClickedAt.Location() = %v, want UTC", event.ClickedAt.Location())
	}
	if event.ClickedAt.Nanosecond()%int(time.Millisecond) != 0 {
		t.Fatalf("ClickedAt = %v, want millisecond precision", event.ClickedAt)
	}
}

func TestNewClickEventIPWithoutPort(t *testing.T) {
	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "https://example.com/path", nil)
	r.RemoteAddr = "198.51.100.9"

	event := NewClickEvent(link.Link{Code: "abc123"}, r, "key")

	mac := hmac.New(sha256.New, []byte("key"))
	_, _ = mac.Write([]byte("198.51.100.9"))
	if want := hex.EncodeToString(mac.Sum(nil)); event.IPHash != want {
		t.Fatalf("IPHash = %q, want %q", event.IPHash, want)
	}
}

func TestNewClickEventDevice(t *testing.T) {
	tests := []struct {
		name string
		ua   string
		want string
	}{
		{name: "iPad", ua: "Mozilla/5.0 (iPad; CPU OS 17_0 like Mac OS X)", want: "tablet"},
		{name: "Android tablet", ua: "Mozilla/5.0 (Linux; Android 13; SM-X700) AppleWebKit", want: "tablet"},
		{name: "Android phone", ua: "Mozilla/5.0 (Linux; Android 13; Pixel 7) AppleWebKit/537 Mobile Safari/537", want: "mobile"},
		{name: "iPhone", ua: "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) Mobile/15E148 Safari", want: "mobile"},
		{name: "Windows", ua: "Mozilla/5.0 (Windows NT 10.0; Win64; x64)", want: "desktop"},
		{name: "Macintosh", ua: "Mozilla/5.0 (Macintosh; Intel Mac OS X 13_0)", want: "desktop"},
		{name: "X11 Linux", ua: "Mozilla/5.0 (X11; Linux x86_64)", want: "desktop"},
		{name: "unknown", ua: "curl/8.0", want: "other"},
		{name: "case insensitive", ua: "IPAD", want: "tablet"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "https://example.com/path", nil)
			r.Header.Set("User-Agent", tt.ua)

			event := NewClickEvent(link.Link{Code: "abc123"}, r, "key")
			if event.Device != tt.want {
				t.Fatalf("Device = %q, want %q for UA %q", event.Device, tt.want, tt.ua)
			}
		})
	}
}

func TestNewClickEventNilRequest(t *testing.T) {
	event := NewClickEvent(link.Link{Code: "abc123"}, nil, "key")

	if len(event.IPHash) != 64 {
		t.Fatalf("len(IPHash) = %d, want 64", len(event.IPHash))
	}
	if event.UserAgent != "" || event.Referer != "" {
		t.Fatalf("nil request populated UserAgent/Referer: %q/%q", event.UserAgent, event.Referer)
	}
}

func TestSchemaVersion(t *testing.T) {
	if SchemaVersion != 1 {
		t.Fatalf("SchemaVersion = %d, want 1", SchemaVersion)
	}
}

func TestClickEventRoundTrip(t *testing.T) {
	event := sampleClickEvent()

	raw, err := json.Marshal(event)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	var got ClickEvent
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}

	if !reflect.DeepEqual(got, event) {
		t.Fatalf("round trip = %#v, want %#v", got, event)
	}
	if got.EventID != event.EventID {
		t.Fatalf("EventID = %s, want %s", got.EventID, event.EventID)
	}
	if !got.ClickedAt.Equal(event.ClickedAt) {
		t.Fatalf("ClickedAt = %v, want %v", got.ClickedAt, event.ClickedAt)
	}
	if got.ClickedAt.Location() != time.UTC {
		t.Fatalf("ClickedAt.Location() = %v, want UTC", got.ClickedAt.Location())
	}
}

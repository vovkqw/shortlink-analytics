// Package events defines the canonical click event shared by producers and consumers.
package events

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/vovkqw/shortlink-analytics/internal/link"
)

// SchemaVersion is the current click event schema version.
const SchemaVersion = 1

// ClickEvent is the Kafka message published for a successful redirect.
type ClickEvent struct {
	// SchemaVersion identifies the event schema.
	SchemaVersion int `json:"schema_version"`
	// EventID is unique per click and is used for deduplication.
	EventID uuid.UUID `json:"event_id"`
	// Code is the short link code.
	Code string `json:"code"`
	// ClickedAt is the click timestamp in UTC.
	ClickedAt time.Time `json:"clicked_at"`
	// IPHash is the keyed hash of the client IP.
	IPHash string `json:"ip_hash"`
	// UserAgent is the raw User-Agent header.
	UserAgent string `json:"user_agent"`
	// Referer is the raw Referer header.
	Referer string `json:"referer"`
	// Device is the parsed device class.
	Device string `json:"device"`
}

// NewClickEvent builds a click event from a resolved link and HTTP request.
func NewClickEvent(l link.Link, r *http.Request, ipHashKey string) ClickEvent {
	remoteIP := ""
	userAgent := ""
	referer := ""
	if r != nil {
		remoteIP = remoteHost(r.RemoteAddr)
		userAgent = r.UserAgent()
		referer = r.Referer()
	}

	mac := hmac.New(sha256.New, []byte(ipHashKey))
	_, _ = mac.Write([]byte(remoteIP))

	return ClickEvent{
		SchemaVersion: SchemaVersion,
		EventID:       uuid.New(),
		Code:          l.Code,
		ClickedAt:     time.Now().UTC().Truncate(time.Millisecond),
		IPHash:        hex.EncodeToString(mac.Sum(nil)),
		UserAgent:     truncateString(userAgent, 512),
		Referer:       truncateString(referer, 2048),
		Device:        deviceClass(userAgent),
	}
}

func remoteHost(remoteAddr string) string {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		return remoteAddr
	}
	return host
}

func truncateString(value string, limit int) string {
	if len(value) <= limit {
		return value
	}
	return value[:limit]
}

func deviceClass(userAgent string) string {
	ua := strings.ToLower(userAgent)

	switch {
	case strings.Contains(ua, "ipad") ||
		strings.Contains(ua, "tablet") ||
		(strings.Contains(ua, "android") && !strings.Contains(ua, "mobile")):
		return "tablet"
	case strings.Contains(ua, "mobile") ||
		strings.Contains(ua, "iphone") ||
		strings.Contains(ua, "android"):
		return "mobile"
	case strings.Contains(ua, "windows") ||
		strings.Contains(ua, "macintosh") ||
		strings.Contains(ua, "x11") ||
		strings.Contains(ua, "linux"):
		return "desktop"
	default:
		return "other"
	}
}

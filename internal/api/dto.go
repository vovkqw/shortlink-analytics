// Package api contains HTTP DTOs, RFC 7807 problems and handlers.
package api

import "time"

// CreateLinkRequest is the request body for POST /api/v1/links.
type CreateLinkRequest struct {
	URL        string     `json:"url"`
	ExpiresAt  *time.Time `json:"expires_at,omitempty"`
	CustomCode string     `json:"custom_code,omitempty"`
}

// CreateLinkResponse is the response body for a created link.
type CreateLinkResponse struct {
	Code      string     `json:"code"`
	ShortURL  string     `json:"short_url"`
	TargetURL string     `json:"target_url"`
	CreatedAt time.Time  `json:"created_at"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
}

// StatsSeriesPoint is one bucket of the stats response.
type StatsSeriesPoint struct {
	TS             time.Time `json:"ts"`
	Clicks         uint64    `json:"clicks"`
	UniqueVisitors uint64    `json:"unique_visitors"`
}

// TopReferer is one referer bucket of the stats response.
type TopReferer struct {
	Referer string `json:"referer"`
	Clicks  uint64 `json:"clicks"`
}

// StatsResponse is the response body for GET /api/v1/links/{code}/stats.
type StatsResponse struct {
	Code           string             `json:"code"`
	From           time.Time          `json:"from"`
	To             time.Time          `json:"to"`
	TotalClicks    uint64             `json:"total_clicks"`
	UniqueVisitors uint64             `json:"unique_visitors"`
	Series         []StatsSeriesPoint `json:"series"`
	TopReferers    []TopReferer       `json:"top_referers"`
	Devices        map[string]uint64  `json:"devices"`
	Approximate    bool               `json:"approximate,omitempty"`
}

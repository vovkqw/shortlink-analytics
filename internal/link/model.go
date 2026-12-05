// Package link contains the link domain model, repository contract and service.
package link

import "time"

// Link is a short link stored in PostgreSQL.
type Link struct {
	ID        int64
	Code      string
	TargetURL string
	CreatedAt time.Time
	ExpiresAt *time.Time
	Disabled  bool
}

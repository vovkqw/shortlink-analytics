package api

import (
	"errors"
	"net/url"
	"regexp"
	"time"
)

var customCodePattern = regexp.MustCompile(`^[A-Za-z0-9]{5,10}$`)

// ValidateCreateLink validates a link creation request.
func ValidateCreateLink(r CreateLinkRequest) error {
	if r.URL == "" {
		return errors.New("url is required")
	}

	parsed, err := url.Parse(r.URL)
	if err != nil {
		return errors.New("url must be a valid URL")
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return errors.New("url must use http or https scheme")
	}
	if parsed.Hostname() == "" {
		return errors.New("url must include a host")
	}
	if parsed.User != nil {
		return errors.New("url must not include userinfo")
	}
	if len(r.URL) < 8 || len(r.URL) > 2048 {
		return errors.New("url must be between 8 and 2048 characters")
	}

	if r.ExpiresAt != nil {
		now := time.Now().UTC()
		expiresAt := r.ExpiresAt.UTC()
		if !expiresAt.After(now) {
			return errors.New("expires_at must be in the future")
		}
		if expiresAt.After(now.AddDate(5, 0, 0)) {
			return errors.New("expires_at must be within 5 years")
		}
	}

	if r.CustomCode != "" && !customCodePattern.MatchString(r.CustomCode) {
		return errors.New("custom_code must be 5-10 alphanumeric characters")
	}

	return nil
}

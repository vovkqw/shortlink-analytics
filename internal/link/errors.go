package link

import "errors"

var (
	// ErrNotFound is returned when a link code does not exist.
	ErrNotFound = errors.New("link not found")
	// ErrExpired is returned when a link is past its expiration time.
	ErrExpired = errors.New("link expired")
	// ErrDisabled is returned when a link has been disabled.
	ErrDisabled = errors.New("link disabled")
	// ErrCodeTaken is returned when a custom code is already in use.
	ErrCodeTaken = errors.New("code already taken")
	// ErrInvalidURL is returned when a target URL is not valid.
	ErrInvalidURL = errors.New("invalid url")
	// ErrUnavailable is returned when a storage dependency is unavailable.
	ErrUnavailable = errors.New("dependency unavailable")
)

package link

import "context"

// Repository persists and reads links.
type Repository interface {
	Create(ctx context.Context, l Link) (Link, error)
	GetByCode(ctx context.Context, code string) (Link, error)
	SetDisabled(ctx context.Context, code string, disabled bool) error
}

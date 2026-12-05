package redisx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/vovkqw/shortlink-analytics/internal/link"
)

type cachedLink struct {
	URL       string     `json:"url"`
	ExpiresAt *time.Time `json:"expires_at"`
	Disabled  bool       `json:"disabled"`
}

// Cache stores short links in Redis.
type Cache struct {
	client *redis.Client
}

// NewCache returns a link cache backed by client.
func NewCache(client *redis.Client) *Cache {
	return &Cache{client: client}
}

// Get returns a cached link and whether it was found.
func (c *Cache) Get(ctx context.Context, code string) (link.Link, bool, error) {
	raw, err := c.client.Get(ctx, cacheKey(code)).Bytes()
	if errors.Is(err, redis.Nil) {
		return link.Link{}, false, nil
	}
	if err != nil {
		return link.Link{}, false, fmt.Errorf("get link cache: %w", err)
	}

	var cached cachedLink
	if err := json.Unmarshal(raw, &cached); err != nil {
		return link.Link{}, false, fmt.Errorf("decode link cache: %w", err)
	}

	return link.Link{
		Code:      code,
		TargetURL: cached.URL,
		ExpiresAt: cached.ExpiresAt,
		Disabled:  cached.Disabled,
	}, true, nil
}

// Set stores a link with the given TTL.
func (c *Cache) Set(ctx context.Context, code string, l link.Link, ttl time.Duration) error {
	raw, err := json.Marshal(cachedLink{
		URL:       l.TargetURL,
		ExpiresAt: l.ExpiresAt,
		Disabled:  l.Disabled,
	})
	if err != nil {
		return fmt.Errorf("encode link cache: %w", err)
	}

	if err := c.client.Set(ctx, cacheKey(code), raw, ttl).Err(); err != nil {
		return fmt.Errorf("set link cache: %w", err)
	}
	return nil
}

// Del removes a link from the cache.
func (c *Cache) Del(ctx context.Context, code string) error {
	if err := c.client.Del(ctx, cacheKey(code)).Err(); err != nil {
		return fmt.Errorf("delete link cache: %w", err)
	}
	return nil
}

func cacheKey(code string) string {
	return "link:" + code
}

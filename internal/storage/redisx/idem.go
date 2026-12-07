package redisx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	idemLockTTL     = 30 * time.Second
	idemResponseTTL = 24 * time.Hour
)

// Idem stores idempotency locks and responses in Redis.
type Idem struct {
	client *redis.Client
}

// NewIdem returns an idempotency store.
func NewIdem(client *redis.Client) *Idem {
	return &Idem{client: client}
}

type idemResponse struct {
	BodyHash string `json:"body_hash"`
	Body     []byte `json:"body"`
}

// Begin tries to acquire an idempotency lock or returns a stored response.
func (i *Idem) Begin(ctx context.Context, key string) (acquired bool, storedHash string, storedBody []byte, err error) {
	if i.client == nil {
		return false, "", nil, errors.New("idem: redis client is nil")
	}

	stored, found, err := i.getResponse(ctx, key)
	if err != nil {
		return false, "", nil, fmt.Errorf("idem begin: get response: %w", err)
	}
	if found {
		return false, stored.BodyHash, stored.Body, nil
	}

	acquired, err = i.client.SetNX(ctx, idemLockKey(key), 1, idemLockTTL).Result()
	if err != nil {
		return false, "", nil, fmt.Errorf("idem begin: set lock: %w", err)
	}
	if acquired {
		return true, "", nil, nil
	}

	stored, found, err = i.getResponse(ctx, key)
	if err != nil {
		return false, "", nil, fmt.Errorf("idem begin: get response after lock: %w", err)
	}
	if found {
		return false, stored.BodyHash, stored.Body, nil
	}
	return false, "", nil, nil
}

// Store saves a response envelope with the idempotency TTL.
func (i *Idem) Store(ctx context.Context, key, bodyHash string, body []byte) error {
	if i.client == nil {
		return errors.New("idem: redis client is nil")
	}

	raw, err := json.Marshal(idemResponse{BodyHash: bodyHash, Body: body})
	if err != nil {
		return fmt.Errorf("idem store: marshal: %w", err)
	}
	if err := i.client.Set(ctx, idemRespKey(key), raw, idemResponseTTL).Err(); err != nil {
		return fmt.Errorf("idem store: set response: %w", err)
	}
	return nil
}

// Delete removes the idempotency lock; the stored response remains.
func (i *Idem) Delete(ctx context.Context, key string) error {
	if i.client == nil {
		return errors.New("idem: redis client is nil")
	}
	if err := i.client.Del(ctx, idemLockKey(key)).Err(); err != nil {
		return fmt.Errorf("idem delete: delete lock: %w", err)
	}
	return nil
}

func (i *Idem) getResponse(ctx context.Context, key string) (idemResponse, bool, error) {
	raw, err := i.client.Get(ctx, idemRespKey(key)).Bytes()
	if errors.Is(err, redis.Nil) {
		return idemResponse{}, false, nil
	}
	if err != nil {
		return idemResponse{}, false, err
	}

	var response idemResponse
	if err := json.Unmarshal(raw, &response); err != nil {
		return idemResponse{}, false, err
	}
	return response, true, nil
}

func idemLockKey(key string) string {
	return "idem:" + key + ":lock"
}

func idemRespKey(key string) string {
	return "idem:" + key + ":resp"
}

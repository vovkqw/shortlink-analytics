// Package analytics provides access to the ClickHouse analytics store.
package analytics

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/vovkqw/shortlink-analytics/internal/config"
)

const (
	pingTimeout         = 5 * time.Second
	defaultMaxOpenConns = 10
)

// New opens a ClickHouse connection and verifies it with a ping.
func New(ctx context.Context, cfg config.Config) (clickhouse.Conn, error) {
	if !hasAddress(cfg.ClickHouseAddrs) {
		return nil, errors.New("clickhouse: no addresses configured")
	}

	maxOpenConns := cfg.ClickHouseMaxOpenConns
	if maxOpenConns <= 0 {
		maxOpenConns = defaultMaxOpenConns
	}

	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: cfg.ClickHouseAddrs,
		Auth: clickhouse.Auth{
			Database: cfg.ClickHouseDB,
			Username: cfg.ClickHouseUser,
			Password: cfg.ClickHousePassword,
		},
		DialTimeout:  5 * time.Second,
		MaxOpenConns: maxOpenConns,
	})
	if err != nil {
		return nil, fmt.Errorf("clickhouse: open: %w", err)
	}

	pingCtx, cancel := context.WithTimeout(ctx, pingTimeout)
	defer cancel()

	if err := conn.Ping(pingCtx); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("clickhouse: ping: %w", err)
	}

	return conn, nil
}

func hasAddress(addrs []string) bool {
	for _, addr := range addrs {
		if strings.TrimSpace(addr) != "" {
			return true
		}
	}
	return false
}

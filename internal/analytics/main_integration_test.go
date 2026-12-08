//go:build integration

package analytics

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	tcclickhouse "github.com/testcontainers/testcontainers-go/modules/clickhouse"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/vovkqw/shortlink-analytics/internal/config"
)

var testClickHouseConfig config.Config

func TestMain(m *testing.M) {
	startCtx, startCancel := context.WithTimeout(context.Background(), 60*time.Second)
	container, err := tcclickhouse.Run(startCtx, "clickhouse/clickhouse-server:24.8",
		tcclickhouse.WithDatabase("analytics"),
		tcclickhouse.WithUsername("default"),
		tcclickhouse.WithPassword("default"),
		testcontainers.WithAdditionalWaitStrategy(
			wait.ForHTTP("/").WithPort("8123/tcp").WithStartupTimeout(60*time.Second),
		),
	)
	if err != nil {
		startCancel()
		fmt.Fprintf(os.Stderr, "clickhouse integration container: %v\n", err)
		os.Exit(1)
	}

	addr, err := container.ConnectionHost(startCtx)
	startCancel()
	if err != nil {
		terminateIntegrationContainer(container)
		fmt.Fprintf(os.Stderr, "clickhouse integration endpoint: %v\n", err)
		os.Exit(1)
	}

	testClickHouseConfig = config.Config{
		ClickHouseAddrs:    []string{addr},
		ClickHouseDB:       "analytics",
		ClickHouseUser:     "default",
		ClickHousePassword: "default",
	}

	migrationCtx, migrationCancel := context.WithTimeout(context.Background(), 60*time.Second)
	err = applyClickHouseMigrations(migrationCtx)
	migrationCancel()
	if err != nil {
		terminateIntegrationContainer(container)
		fmt.Fprintf(os.Stderr, "clickhouse integration migrations: %v\n", err)
		os.Exit(1)
	}

	code := m.Run()
	terminateIntegrationContainer(container)
	os.Exit(code)
}

func terminateIntegrationContainer(container *tcclickhouse.ClickHouseContainer) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := container.Terminate(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "clickhouse integration terminate: %v\n", err)
	}
}

func applyClickHouseMigrations(ctx context.Context) error {
	conn, err := New(ctx, testClickHouseConfig)
	if err != nil {
		return fmt.Errorf("open connection: %w", err)
	}
	defer func() {
		_ = conn.Close()
	}()

	files, err := filepath.Glob("../../migrations/clickhouse/*.sql")
	if err != nil {
		return fmt.Errorf("glob migrations: %w", err)
	}
	if len(files) == 0 {
		return fmt.Errorf("no ClickHouse migrations found")
	}
	sort.Strings(files)

	for _, file := range files {
		raw, err := os.ReadFile(file) //nolint:gosec // path is a repository migration
		if err != nil {
			return fmt.Errorf("read %s: %w", file, err)
		}
		for _, statement := range strings.Split(string(raw), ";") {
			statement = strings.TrimSpace(statement)
			if statement == "" {
				continue
			}
			if err := conn.Exec(ctx, statement); err != nil {
				return fmt.Errorf("apply %s: %w", filepath.Base(file), err)
			}
		}
	}

	for _, table := range []string{"clicks", "clicks_hourly", "clicks_hourly_mv"} {
		var count uint64
		if err := conn.QueryRow(ctx,
			"SELECT count() FROM system.tables WHERE database = 'analytics' AND name = ?",
			table,
		).Scan(&count); err != nil {
			return fmt.Errorf("verify table %s: %w", table, err)
		}
		if count != 1 {
			return fmt.Errorf("table analytics.%s not found", table)
		}
	}
	return nil
}

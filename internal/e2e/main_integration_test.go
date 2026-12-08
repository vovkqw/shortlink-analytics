//go:build integration

package e2e

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/jackc/pgx/v5"
	"github.com/testcontainers/testcontainers-go"
	tcclickhouse "github.com/testcontainers/testcontainers-go/modules/clickhouse"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
	tcredpanda "github.com/testcontainers/testcontainers-go/modules/redpanda"
	"github.com/testcontainers/testcontainers-go/wait"
)

var (
	e2ePostgresDSN    string
	e2eRedisAddr      string
	e2eKafkaBroker    string
	e2eClickHouseAddr string
)

func TestMain(m *testing.M) {
	containers := make([]testcontainers.Container, 0, 4)
	terminate := func() {
		terminateContainers(containers)
	}

	startCtx, cancelStart := context.WithTimeout(context.Background(), 30*time.Second)
	pgContainer, err := tcpostgres.Run(startCtx, "postgres:16-alpine",
		tcpostgres.WithDatabase("shortlink"),
		tcpostgres.WithUsername("shortlink"),
		tcpostgres.WithPassword("shortlink"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(30*time.Second),
		),
	)
	cancelStart()
	if err != nil {
		if pgContainer != nil {
			containers = append(containers, pgContainer)
		}
		fmt.Fprintf(os.Stderr, "e2e postgres container: %v\n", err)
		terminate()
		os.Exit(1)
	}
	containers = append(containers, pgContainer)

	e2ePostgresDSN, err = pgContainer.ConnectionString(context.Background(), "sslmode=disable")
	if err != nil {
		fmt.Fprintf(os.Stderr, "e2e postgres connection string: %v\n", err)
		terminate()
		os.Exit(1)
	}
	if err := applyPostgresMigrations(e2ePostgresDSN); err != nil {
		fmt.Fprintf(os.Stderr, "e2e postgres migrations: %v\n", err)
		terminate()
		os.Exit(1)
	}

	redisCtx, cancelRedis := context.WithTimeout(context.Background(), 30*time.Second)
	redisContainer, err := tcredis.Run(redisCtx, "redis:7-alpine",
		testcontainers.WithWaitStrategy(
			wait.ForLog("Ready to accept connections").
				WithStartupTimeout(30*time.Second),
		),
	)
	cancelRedis()
	if err != nil {
		if redisContainer != nil {
			containers = append(containers, redisContainer)
		}
		fmt.Fprintf(os.Stderr, "e2e redis container: %v\n", err)
		terminate()
		os.Exit(1)
	}
	containers = append(containers, redisContainer)

	redisURL, err := redisContainer.ConnectionString(context.Background())
	if err != nil {
		fmt.Fprintf(os.Stderr, "e2e redis connection string: %v\n", err)
		terminate()
		os.Exit(1)
	}
	parsedRedis, err := url.Parse(redisURL)
	if err != nil {
		fmt.Fprintf(os.Stderr, "e2e redis URL: %v\n", err)
		terminate()
		os.Exit(1)
	}
	e2eRedisAddr = parsedRedis.Host

	kafkaCtx, cancelKafka := context.WithTimeout(context.Background(), 90*time.Second)
	redpandaContainer, err := tcredpanda.Run(kafkaCtx, "redpandadata/redpanda:v25.2.4")
	cancelKafka()
	if err != nil {
		if redpandaContainer != nil {
			containers = append(containers, redpandaContainer)
		}
		fmt.Fprintf(os.Stderr, "e2e redpanda container: %v\n", err)
		terminate()
		os.Exit(1)
	}
	containers = append(containers, redpandaContainer)

	e2eKafkaBroker, err = redpandaContainer.KafkaSeedBroker(context.Background())
	if err != nil {
		fmt.Fprintf(os.Stderr, "e2e redpanda broker: %v\n", err)
		terminate()
		os.Exit(1)
	}

	chCtx, cancelCH := context.WithTimeout(context.Background(), 90*time.Second)
	chContainer, err := tcclickhouse.Run(chCtx, "clickhouse/clickhouse-server:24.8",
		tcclickhouse.WithDatabase("analytics"),
		tcclickhouse.WithUsername("default"),
		tcclickhouse.WithPassword("default"),
	)
	cancelCH()
	if err != nil {
		if chContainer != nil {
			containers = append(containers, chContainer)
		}
		fmt.Fprintf(os.Stderr, "e2e clickhouse container: %v\n", err)
		terminate()
		os.Exit(1)
	}
	containers = append(containers, chContainer)

	e2eClickHouseAddr, err = chContainer.ConnectionHost(context.Background())
	if err != nil {
		fmt.Fprintf(os.Stderr, "e2e clickhouse host: %v\n", err)
		terminate()
		os.Exit(1)
	}
	if err := applyClickHouseMigrations(e2eClickHouseAddr); err != nil {
		fmt.Fprintf(os.Stderr, "e2e clickhouse migrations: %v\n", err)
		terminate()
		os.Exit(1)
	}

	code := m.Run()
	terminate()
	os.Exit(code)
}

func applyPostgresMigrations(dsn string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return fmt.Errorf("parse dsn: %w", err)
	}
	cfg.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol

	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer func() {
		_ = conn.Close(context.Background())
	}()

	files, err := filepath.Glob("../../migrations/*.up.sql")
	if err != nil {
		return fmt.Errorf("glob migrations: %w", err)
	}
	sort.Strings(files)
	if len(files) == 0 {
		return fmt.Errorf("no postgres migrations found")
	}
	for _, path := range files {
		query, err := os.ReadFile(path) //nolint:gosec // path is a repository migration
		if err != nil {
			return fmt.Errorf("read %s: %w", filepath.Base(path), err)
		}
		if _, err := conn.Exec(ctx, string(query)); err != nil {
			return fmt.Errorf("apply %s: %w", filepath.Base(path), err)
		}
	}

	var exists bool
	if err := conn.QueryRow(ctx, "SELECT to_regclass('public.links') IS NOT NULL").Scan(&exists); err != nil {
		return fmt.Errorf("check links table: %w", err)
	}
	if !exists {
		return fmt.Errorf("links table was not created")
	}
	return nil
}

func applyClickHouseMigrations(addr string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{addr},
		Auth: clickhouse.Auth{Database: "analytics", Username: "default", Password: "default"},
	})
	if err != nil {
		return fmt.Errorf("open: %w", err)
	}
	defer func() {
		_ = conn.Close()
	}()
	if err := conn.Ping(ctx); err != nil {
		return fmt.Errorf("ping: %w", err)
	}

	files, err := filepath.Glob("../../migrations/clickhouse/*.sql")
	if err != nil {
		return fmt.Errorf("glob migrations: %w", err)
	}
	sort.Strings(files)
	if len(files) == 0 {
		return fmt.Errorf("no clickhouse migrations found")
	}
	for _, path := range files {
		query, err := os.ReadFile(path) //nolint:gosec // path is a repository migration
		if err != nil {
			return fmt.Errorf("read %s: %w", filepath.Base(path), err)
		}
		for _, statement := range strings.Split(string(query), ";") {
			statement = strings.TrimSpace(statement)
			if statement == "" || strings.HasPrefix(statement, "--") {
				continue
			}
			if err := conn.Exec(ctx, statement); err != nil {
				return fmt.Errorf("apply %s: %w", filepath.Base(path), err)
			}
		}
	}

	var tables uint64
	if err := conn.QueryRow(ctx,
		`SELECT count() FROM system.tables
		 WHERE database = 'analytics' AND name IN ('clicks', 'clicks_hourly', 'clicks_hourly_mv')`,
	).Scan(&tables); err != nil {
		return fmt.Errorf("check tables: %w", err)
	}
	if tables != 3 {
		return fmt.Errorf("clickhouse tables = %d, want 3", tables)
	}
	return nil
}

func terminateContainers(containers []testcontainers.Container) {
	for _, container := range containers {
		if container == nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		_ = testcontainers.TerminateContainer(
			container,
			testcontainers.StopContext(ctx),
			testcontainers.StopTimeout(30*time.Second),
		)
		cancel()
	}
}

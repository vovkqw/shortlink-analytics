//go:build integration

package postgres

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

var testDSN string

func TestMain(m *testing.M) {
	os.Exit(runTestMain(m))
}

func runTestMain(m *testing.M) int {
	startCtx, cancelStart := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancelStart()

	container, err := tcpostgres.Run(startCtx, "postgres:16-alpine",
		tcpostgres.WithDatabase("shortlink"),
		tcpostgres.WithUsername("shortlink"),
		tcpostgres.WithPassword("shortlink"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(30*time.Second),
		),
	)
	if err != nil {
		fmt.Fprintf(os.Stderr, "postgres test container: %v\n", err)
		return 1
	}

	testDSN, err = container.ConnectionString(startCtx, "sslmode=disable")
	if err != nil {
		fmt.Fprintf(os.Stderr, "postgres test container connection string: %v\n", err)
		terminateTestContainer(container)
		return 1
	}

	if err := applyMigrations(testDSN); err != nil {
		fmt.Fprintf(os.Stderr, "postgres test migrations: %v\n", err)
		terminateTestContainer(container)
		return 1
	}

	code := m.Run()
	terminateTestContainer(container)
	return code
}

func applyMigrations(dsn string) error {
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

	files, err := filepath.Glob("../../../migrations/*.up.sql")
	if err != nil {
		return fmt.Errorf("glob migrations: %w", err)
	}
	sort.Strings(files)
	if len(files) == 0 {
		return fmt.Errorf("no up migrations found")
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

func terminateTestContainer(container *tcpostgres.PostgresContainer) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := testcontainers.TerminateContainer(
		container,
		testcontainers.StopContext(ctx),
		testcontainers.StopTimeout(30*time.Second),
	); err != nil {
		fmt.Fprintf(os.Stderr, "postgres test container terminate: %v\n", err)
	}
}

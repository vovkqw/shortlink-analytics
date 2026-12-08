//go:build integration

package degradation

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	mobcontainer "github.com/moby/moby/api/types/container"
	mobnetwork "github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
	"github.com/testcontainers/testcontainers-go/wait"
)

var (
	degradationPostgresDSN string
	degradationPostgres    *tcpostgres.PostgresContainer
	degradationRedis       *tcredis.RedisContainer

	redisAddrMu sync.RWMutex
	redisAddr   string
)

func currentRedisAddr() string {
	redisAddrMu.RLock()
	defer redisAddrMu.RUnlock()
	return redisAddr
}

func setRedisAddr(addr string) {
	redisAddrMu.Lock()
	defer redisAddrMu.Unlock()
	redisAddr = addr
}

func TestMain(m *testing.M) {
	containers := make([]testcontainers.Container, 0, 2)
	terminate := func() {
		terminateContainers(containers)
	}

	pgHostPort, err := freeHostPort()
	if err != nil {
		fmt.Fprintf(os.Stderr, "reserve postgres host port: %v\n", err)
		os.Exit(1)
	}
	pgCtx, cancelPG := context.WithTimeout(context.Background(), 30*time.Second)
	pg, err := tcpostgres.Run(pgCtx, "postgres:16-alpine",
		tcpostgres.WithDatabase("shortlink"),
		tcpostgres.WithUsername("shortlink"),
		tcpostgres.WithPassword("shortlink"),
		bindHostPort("5432/tcp", pgHostPort),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(30*time.Second),
		),
	)
	cancelPG()
	if err != nil {
		if pg != nil {
			containers = append(containers, pg)
		}
		fmt.Fprintf(os.Stderr, "degradation postgres container: %v\n", err)
		terminate()
		os.Exit(1)
	}
	degradationPostgres = pg
	containers = append(containers, pg)

	degradationPostgresDSN, err = pg.ConnectionString(context.Background(), "sslmode=disable")
	if err != nil {
		fmt.Fprintf(os.Stderr, "degradation postgres connection string: %v\n", err)
		terminate()
		os.Exit(1)
	}
	if err := applyPostgresMigrations(degradationPostgresDSN); err != nil {
		fmt.Fprintf(os.Stderr, "degradation postgres migrations: %v\n", err)
		terminate()
		os.Exit(1)
	}

	redisHostPort, err := freeHostPort()
	if err != nil {
		fmt.Fprintf(os.Stderr, "reserve redis host port: %v\n", err)
		terminate()
		os.Exit(1)
	}
	redisCtx, cancelRedis := context.WithTimeout(context.Background(), 30*time.Second)
	redisC, err := tcredis.Run(redisCtx, "redis:7-alpine",
		bindHostPort("6379/tcp", redisHostPort),
		testcontainers.WithWaitStrategy(
			wait.ForLog("Ready to accept connections").WithStartupTimeout(30*time.Second),
		),
	)
	cancelRedis()
	if err != nil {
		if redisC != nil {
			containers = append(containers, redisC)
		}
		fmt.Fprintf(os.Stderr, "degradation redis container: %v\n", err)
		terminate()
		os.Exit(1)
	}
	degradationRedis = redisC
	containers = append(containers, redisC)

	redisURL, err := redisC.ConnectionString(context.Background())
	if err != nil {
		fmt.Fprintf(os.Stderr, "degradation redis connection string: %v\n", err)
		terminate()
		os.Exit(1)
	}
	parsedRedis, err := url.Parse(redisURL)
	if err != nil {
		fmt.Fprintf(os.Stderr, "degradation redis URL: %v\n", err)
		terminate()
		os.Exit(1)
	}
	setRedisAddr(parsedRedis.Host)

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
		raw, err := os.ReadFile(path) //nolint:gosec // repository migration path
		if err != nil {
			return fmt.Errorf("read %s: %w", filepath.Base(path), err)
		}
		if _, err := conn.Exec(ctx, string(raw)); err != nil {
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

func freeHostPort() (int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer func() {
		_ = listener.Close()
	}()
	return listener.Addr().(*net.TCPAddr).Port, nil
}

func bindHostPort(containerPort string, hostPort int) testcontainers.CustomizeRequestOption {
	port := mobnetwork.MustParsePort(containerPort)
	return testcontainers.WithHostConfigModifier(func(hostConfig *mobcontainer.HostConfig) {
		hostConfig.PortBindings = mobnetwork.PortMap{
			port: []mobnetwork.PortBinding{{HostPort: strconv.Itoa(hostPort)}},
		}
	})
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

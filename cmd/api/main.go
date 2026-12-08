// Command api starts the ShortLink Analytics HTTP server.
package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/vovkqw/shortlink-analytics/internal/analytics"
	"github.com/vovkqw/shortlink-analytics/internal/api"
	"github.com/vovkqw/shortlink-analytics/internal/config"
	"github.com/vovkqw/shortlink-analytics/internal/events"
	"github.com/vovkqw/shortlink-analytics/internal/link"
	"github.com/vovkqw/shortlink-analytics/internal/observability"
	"github.com/vovkqw/shortlink-analytics/internal/redirect"
	"github.com/vovkqw/shortlink-analytics/internal/storage/postgres"
	"github.com/vovkqw/shortlink-analytics/internal/storage/redisx"
)

var version = "dev"

const cleanupBudget = 3 * time.Second

func main() {
	os.Exit(run())
}

func run() int {
	if wantsHealthcheck(os.Args) {
		return runHealthcheck("HTTP_ADDR", ":8080")
	}

	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		return 1
	}

	logger := observability.New(cfg.LogLevel, "api", version)
	registry := observability.NewRegistry(version)
	cacheMetrics := observability.NewCacheMetrics(registry)
	httpMetrics := observability.NewHTTPMetrics(registry)
	producerMetrics := observability.NewProducerMetrics(registry)

	var (
		closeProducer        func(context.Context) error
		closePool            func()
		closeRedis           func() error
		closeCH              func() error
		closeMetrics         func(context.Context) error
		closeCreateLimiter   func()
		closeRedirectLimiter func()
		cleanupOnce          sync.Once
	)

	createLimiter := api.NewRateLimiter(cfg.RateLimitRPS, cfg.RateLimitBurst, "create", httpMetrics)
	redirectLimiter := api.NewRateLimiter(cfg.RateLimitRPS*100, cfg.RateLimitBurst*100, "redirect", httpMetrics)
	closeCreateLimiter = createLimiter.Close
	closeRedirectLimiter = redirectLimiter.Close

	cleanup := func(ctx context.Context) {
		cleanupOnce.Do(func() {
			if closeCreateLimiter != nil {
				closeCreateLimiter()
			}
			if closeRedirectLimiter != nil {
				closeRedirectLimiter()
			}
			if closeProducer != nil {
				if err := closeProducer(ctx); err != nil {
					logger.Error("producer close failed", "error", err)
				}
			}
			if closePool != nil {
				closePool()
			}
			if closeRedis != nil {
				if err := closeRedis(); err != nil {
					logger.Error("redis close failed", "error", err)
				}
			}
			if closeCH != nil {
				if err := closeCH(); err != nil {
					logger.Error("clickhouse close failed", "error", err)
				}
			}
			if closeMetrics != nil {
				if err := closeMetrics(ctx); err != nil {
					logger.Error("metrics server shutdown failed", "error", err)
				}
			}
		})
	}

	// Fallback for startup errors and abnormal server exits.
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		cleanup(ctx)
	}()

	pool, err := postgres.New(context.Background(), cfg.DatabaseURL, postgres.WithPoolSize(cfg.PGMaxConns, cfg.PGMinConns))
	if err != nil {
		logger.Error("postgres pool init failed", "error", err)
		return 1
	}
	closePool = pool.Close

	redisClient, err := redisx.New(cfg.RedisAddr, cfg.RedisPassword, redisx.WithPoolSize(cfg.RedisPoolSize))
	if err != nil {
		logger.Error("redis client init failed", "error", err)
		return 1
	}
	closeRedis = redisClient.Close

	chConn, err := analytics.New(context.Background(), cfg)
	if err != nil {
		logger.Error("clickhouse connection failed", "error", err)
	} else {
		closeCH = chConn.Close
		logger.Info("clickhouse connected", "database", cfg.ClickHouseDB)
	}

	producer := events.NewProducer(events.ProducerConfig{
		Brokers:       cfg.KafkaBrokers,
		Topic:         cfg.KafkaTopicClicks,
		Buffer:        cfg.ProducerBuffer,
		Batch:         cfg.ProducerBatch,
		FlushInterval: cfg.ProducerFlushInterval,
	}, producerMetrics, logger)
	closeProducer = producer.Close
	logger.Info("kafka producer started",
		"topic", cfg.KafkaTopicClicks,
		"buffer", cfg.ProducerBuffer,
		"batch", cfg.ProducerBatch,
		"flush_interval", cfg.ProducerFlushInterval.String(),
	)

	linkRepo := postgres.NewLinkRepository(pool)
	cache := redisx.NewCache(redisClient)
	linkSvc := link.NewService(linkRepo, cfg.CodeLength, link.WithCache(cache))
	idem := redisx.NewIdem(redisClient)
	redirectSvc := redirect.NewService(linkRepo, cache, cfg.CacheTTL, logger, cacheMetrics)
	router := api.NewRouter(api.Deps{
		Logger:              logger,
		Links:               linkSvc,
		Idempotency:         idem,
		LinkLookup:          linkSvc,
		Stats:               analytics.NewRepo(chConn, logger),
		Redirects:           redirectSvc,
		Publisher:           producer,
		CreateRateLimiter:   createLimiter,
		RedirectRateLimiter: redirectLimiter,
		IPHashKey:           cfg.IPHashKey,
		APIKey:              cfg.APIKey,
		PublicBaseURL:       cfg.PublicBaseURL,
		TrustProxy:          cfg.TrustProxy,
		Health:              healthz,
		Ready:               readyz(pool, redisPinger{client: redisClient}),
		Metrics:             httpMetrics,
	})

	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	metricsMux := http.NewServeMux()
	metricsMux.Handle("GET /metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	metricsSrv := &http.Server{
		Addr:              cfg.MetricsAddr,
		Handler:           metricsMux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	closeMetrics = metricsSrv.Shutdown

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.ListenAndServe()
	}()
	go func() {
		if err := metricsSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("metrics server failed", "error", err)
		}
	}()

	logger.Info("server started", "addr", cfg.HTTPAddr, "metrics_addr", cfg.MetricsAddr)

	select {
	case err := <-serveErr:
		if errors.Is(err, http.ErrServerClosed) {
			return 0
		}
		logger.Error("server failed", "error", err)
		return 1
	case <-ctx.Done():
		stop()
		logger.Info("shutdown started")

		started := time.Now()
		srvBudget := cfg.ShutdownTimeout - cleanupBudget
		if srvBudget <= 0 {
			srvBudget = cfg.ShutdownTimeout
		}
		srvCtx, cancelSrv := context.WithTimeout(context.Background(), srvBudget)
		shutdownErr := srv.Shutdown(srvCtx)
		cancelSrv()
		if shutdownErr != nil {
			logger.Error("shutdown failed", "error", shutdownErr)
		}

		cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), cleanupBudget)
		cleanup(cleanupCtx)
		cancelCleanup()

		logger.Info("shutdown complete", "duration_ms", time.Since(started).Milliseconds())
		if shutdownErr != nil {
			return 1
		}
		return 0
	}
}

func healthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

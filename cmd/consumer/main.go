// Command consumer reads click events from Kafka and writes them to ClickHouse.
package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/segmentio/kafka-go"
	"github.com/vovkqw/shortlink-analytics/internal/analytics"
	"github.com/vovkqw/shortlink-analytics/internal/config"
	"github.com/vovkqw/shortlink-analytics/internal/consumer"
	"github.com/vovkqw/shortlink-analytics/internal/observability"
	"github.com/vovkqw/shortlink-analytics/internal/storage/redisx"
)

var version = "dev"

func main() {
	os.Exit(run())
}

func readerConfig(cfg config.Config) kafka.ReaderConfig {
	return kafka.ReaderConfig{
		Brokers:        cfg.KafkaBrokers,
		GroupID:        cfg.KafkaConsumerGroup,
		Topic:          cfg.KafkaTopicClicks,
		MinBytes:       1,
		MaxBytes:       10 << 20,
		CommitInterval: 0,
		StartOffset:    kafka.FirstOffset,
	}
}

func run() int {
	if wantsHealthcheck(os.Args) {
		return runHealthcheck("METRICS_ADDR", ":9091")
	}

	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		return 1
	}

	logger := observability.New(cfg.LogLevel, "consumer", version)
	registry := observability.NewRegistry(version)
	consumerMetrics := observability.NewConsumerMetrics(registry)

	var (
		closeReader  func() error
		closeCH      func() error
		closeRedis   func() error
		closeMetrics func(context.Context) error
		cleanupOnce  sync.Once
	)

	cleanup := func(ctx context.Context) {
		cleanupOnce.Do(func() {
			if closeReader != nil {
				if err := closeReader(); err != nil {
					logger.Error("kafka reader close failed", "error", err)
				}
			}
			if closeCH != nil {
				if err := closeCH(); err != nil {
					logger.Error("clickhouse close failed", "error", err)
				}
			}
			if closeRedis != nil {
				if err := closeRedis(); err != nil {
					logger.Error("redis close failed", "error", err)
				}
			}
			if closeMetrics != nil {
				if err := closeMetrics(ctx); err != nil {
					logger.Error("metrics server shutdown failed", "error", err)
				}
			}
		})
	}

	// Fallback for startup errors and abnormal consumer exits.
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		cleanup(ctx)
	}()

	chConn, err := analytics.New(context.Background(), cfg)
	if err != nil {
		logger.Error("clickhouse connection failed", "error", err)
		return 1
	}
	closeCH = chConn.Close

	redisClient, err := redisx.New(cfg.RedisAddr, cfg.RedisPassword, redisx.WithPoolSize(cfg.RedisPoolSize))
	if err != nil {
		logger.Error("redis client init failed", "error", err)
		return 1
	}
	closeRedis = redisClient.Close
	dedup := redisx.NewDedup(redisClient, cfg.DedupTTL)

	reader := kafka.NewReader(readerConfig(cfg))
	closeReader = reader.Close

	consumerSvc := consumer.New(
		reader,
		analytics.NewRepo(chConn, logger),
		consumer.Options{
			BatchSize:       cfg.ConsumerBatch,
			FlushInterval:   cfg.ConsumerFlushInterval,
			ShutdownTimeout: cfg.ShutdownTimeout,
			Dedup:           dedup,
		},
		consumerMetrics,
		logger,
	)

	metricsMux := http.NewServeMux()
	metricsMux.Handle("GET /metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	metricsMux.Handle("GET /healthz", consumerHealthz(consumerSvc))
	metricsSrv := &http.Server{
		Addr:              cfg.MetricsAddr,
		Handler:           metricsMux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	closeMetrics = metricsSrv.Shutdown
	go func() {
		if err := metricsSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("metrics server failed", "error", err)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownStarted := make(chan time.Time, 1)
	go func() {
		<-ctx.Done()
		started := time.Now()
		logger.Info("shutdown started")
		stop()
		shutdownStarted <- started
	}()

	logger.Info("consumer started",
		"topic", cfg.KafkaTopicClicks,
		"group", cfg.KafkaConsumerGroup,
		"batch", cfg.ConsumerBatch,
		"flush_interval", cfg.ConsumerFlushInterval.String(),
		"metrics_addr", cfg.MetricsAddr,
	)

	runErr := consumerSvc.Run(ctx)
	if runErr != nil {
		logger.Error("consumer stopped", "error", runErr)
	} else {
		logger.Info("consumer stopped")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	cleanup(shutdownCtx)

	if ctx.Err() != nil {
		started := time.Now()
		select {
		case started = <-shutdownStarted:
		default:
		}
		logger.Info("shutdown complete", "duration_ms", time.Since(started).Milliseconds())
	}

	if runErr != nil {
		return 1
	}
	return 0
}

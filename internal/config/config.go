// Package config loads and validates process configuration from environment variables.
package config

import (
	"errors"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"
)

// Config contains all runtime settings of the service.
type Config struct {
	HTTPAddr               string
	PublicBaseURL          string
	APIKey                 string
	IPHashKey              string
	TrustProxy             bool
	DatabaseURL            string
	PGMaxConns             int
	PGMinConns             int
	RedisAddr              string
	RedisPassword          string
	RedisPoolSize          int
	KafkaBrokers           []string
	KafkaTopicClicks       string
	KafkaConsumerGroup     string
	ClickHouseAddrs        []string
	ClickHouseDB           string
	ClickHouseUser         string
	ClickHousePassword     string
	ClickHouseMaxOpenConns int
	CodeLength             int
	CacheTTL               time.Duration
	DedupTTL               time.Duration
	ProducerBuffer         int
	ProducerBatch          int
	ProducerFlushInterval  time.Duration
	ConsumerBatch          int
	ConsumerFlushInterval  time.Duration
	RateLimitRPS           float64
	RateLimitBurst         int
	ShutdownTimeout        time.Duration
	LogLevel               string
	MetricsAddr            string
}

// Load reads configuration from the environment and returns all validation errors at once.
func Load() (Config, error) {
	cfg := Config{
		HTTPAddr:               stringEnv("HTTP_ADDR", ":8080"),
		PublicBaseURL:          stringEnv("PUBLIC_BASE_URL", "http://localhost:8080"),
		TrustProxy:             false,
		PGMaxConns:             defaultPGMaxConns(),
		PGMinConns:             2,
		RedisAddr:              stringEnv("REDIS_ADDR", "localhost:6379"),
		RedisPassword:          os.Getenv("REDIS_PASSWORD"),
		RedisPoolSize:          20,
		KafkaBrokers:           csvEnv("KAFKA_BROKERS", []string{"localhost:29092"}),
		KafkaTopicClicks:       stringEnv("KAFKA_TOPIC_CLICKS", "link.clicks"),
		KafkaConsumerGroup:     stringEnv("KAFKA_CONSUMER_GROUP", "shortlink-analytics"),
		ClickHouseAddrs:        csvEnv("CLICKHOUSE_ADDRS", []string{"localhost:9000"}),
		ClickHouseDB:           stringEnv("CLICKHOUSE_DB", "analytics"),
		ClickHouseUser:         stringEnv("CLICKHOUSE_USER", "default"),
		ClickHousePassword:     os.Getenv("CLICKHOUSE_PASSWORD"),
		ClickHouseMaxOpenConns: 10,
		CodeLength:             7,
		CacheTTL:               time.Hour,
		DedupTTL:               24 * time.Hour,
		ProducerBuffer:         50000,
		ProducerBatch:          500,
		ProducerFlushInterval:  100 * time.Millisecond,
		ConsumerBatch:          1000,
		ConsumerFlushInterval:  time.Second,
		RateLimitRPS:           50,
		RateLimitBurst:         100,
		ShutdownTimeout:        10 * time.Second,
		LogLevel:               stringEnv("LOG_LEVEL", "info"),
		MetricsAddr:            stringEnv("METRICS_ADDR", ":9091"),
	}

	var errs []error
	var missing []string

	cfg.APIKey = os.Getenv("API_KEY")
	if cfg.APIKey == "" {
		missing = append(missing, "API_KEY")
	}

	cfg.DatabaseURL = os.Getenv("DATABASE_URL")
	if cfg.DatabaseURL == "" {
		missing = append(missing, "DATABASE_URL")
	}

	cfg.IPHashKey = os.Getenv("IP_HASH_KEY")
	if cfg.IPHashKey == "" {
		missing = append(missing, "IP_HASH_KEY")
	} else if len(cfg.IPHashKey) < 32 {
		errs = append(errs, errors.New("IP_HASH_KEY must be at least 32 bytes"))
	}

	if len(missing) > 0 {
		errs = append([]error{fmt.Errorf("missing required env: %s", strings.Join(missing, ", "))}, errs...)
	}

	parseBool("TRUST_PROXY", &cfg.TrustProxy, &errs)
	parseInt("CODE_LENGTH", &cfg.CodeLength, &errs)
	if cfg.CodeLength < 5 || cfg.CodeLength > 10 {
		errs = append(errs, errors.New("CODE_LENGTH must be between 5 and 10"))
	}
	parseInt("PG_MAX_CONNS", &cfg.PGMaxConns, &errs)
	parseInt("PG_MIN_CONNS", &cfg.PGMinConns, &errs)
	parseInt("REDIS_POOL_SIZE", &cfg.RedisPoolSize, &errs)
	parseInt("CLICKHOUSE_MAX_OPEN_CONNS", &cfg.ClickHouseMaxOpenConns, &errs)
	parseDuration("CACHE_TTL", &cfg.CacheTTL, &errs)
	parseDuration("DEDUP_TTL", &cfg.DedupTTL, &errs)
	parseInt("PRODUCER_BUFFER", &cfg.ProducerBuffer, &errs)
	parseInt("PRODUCER_BATCH", &cfg.ProducerBatch, &errs)
	parseDuration("PRODUCER_FLUSH_INTERVAL", &cfg.ProducerFlushInterval, &errs)
	parseInt("CONSUMER_BATCH", &cfg.ConsumerBatch, &errs)
	parseDuration("CONSUMER_FLUSH_INTERVAL", &cfg.ConsumerFlushInterval, &errs)
	parseFloat("RATE_LIMIT_RPS", &cfg.RateLimitRPS, &errs)
	parseInt("RATE_LIMIT_BURST", &cfg.RateLimitBurst, &errs)
	parseDuration("SHUTDOWN_TIMEOUT", &cfg.ShutdownTimeout, &errs)

	if cfg.PGMaxConns < 1 {
		errs = append(errs, errors.New("PG_MAX_CONNS must be at least 1"))
	} else if cfg.PGMinConns > cfg.PGMaxConns {
		errs = append(errs, errors.New("PG_MIN_CONNS must be less than or equal to PG_MAX_CONNS"))
	}
	if cfg.PGMinConns < 0 {
		errs = append(errs, errors.New("PG_MIN_CONNS must be non-negative"))
	}
	if cfg.RedisPoolSize < 1 {
		errs = append(errs, errors.New("REDIS_POOL_SIZE must be at least 1"))
	}
	if cfg.ClickHouseMaxOpenConns < 1 {
		errs = append(errs, errors.New("CLICKHOUSE_MAX_OPEN_CONNS must be at least 1"))
	}

	if err := errors.Join(errs...); err != nil {
		return Config{}, fmt.Errorf("config: %w", err)
	}

	return cfg, nil
}

// defaultPGMaxConns sizes the PostgreSQL pool for concurrent handlers:
// four connections per available CPU keeps redirects and API writes from
// queueing on the pool without exhausting PostgreSQL's own max_connections.
func defaultPGMaxConns() int {
	return 4 * runtime.GOMAXPROCS(0)
}

func stringEnv(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func csvEnv(name string, fallback []string) []string {
	raw := os.Getenv(name)
	if raw == "" {
		return fallback
	}

	parts := strings.Split(raw, ",")
	values := make([]string, 0, len(parts))
	for _, part := range parts {
		value := strings.TrimSpace(part)
		if value != "" {
			values = append(values, value)
		}
	}
	return values
}

func parseInt(name string, target *int, errs *[]error) {
	raw := os.Getenv(name)
	if raw == "" {
		return
	}

	value, err := strconv.Atoi(raw)
	if err != nil {
		*errs = append(*errs, fmt.Errorf("%s: %w", name, err))
		return
	}
	*target = value
}

func parseFloat(name string, target *float64, errs *[]error) {
	raw := os.Getenv(name)
	if raw == "" {
		return
	}

	value, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		*errs = append(*errs, fmt.Errorf("%s: %w", name, err))
		return
	}
	*target = value
}

func parseBool(name string, target *bool, errs *[]error) {
	raw := os.Getenv(name)
	if raw == "" {
		return
	}

	value, err := strconv.ParseBool(raw)
	if err != nil {
		*errs = append(*errs, fmt.Errorf("%s: %w", name, err))
		return
	}
	*target = value
}

func parseDuration(name string, target *time.Duration, errs *[]error) {
	raw := os.Getenv(name)
	if raw == "" {
		return
	}

	value, err := time.ParseDuration(raw)
	if err != nil {
		*errs = append(*errs, fmt.Errorf("%s: %w", name, err))
		return
	}
	*target = value
}

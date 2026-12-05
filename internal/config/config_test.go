package config

import (
	"net/url"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"
)

var allEnvVars = []string{
	"HTTP_ADDR",
	"PUBLIC_BASE_URL",
	"API_KEY",
	"IP_HASH_KEY",
	"TRUST_PROXY",
	"DATABASE_URL",
	"PG_MAX_CONNS",
	"PG_MIN_CONNS",
	"REDIS_ADDR",
	"REDIS_PASSWORD",
	"REDIS_POOL_SIZE",
	"KAFKA_BROKERS",
	"KAFKA_TOPIC_CLICKS",
	"KAFKA_CONSUMER_GROUP",
	"CLICKHOUSE_ADDRS",
	"CLICKHOUSE_DB",
	"CLICKHOUSE_USER",
	"CLICKHOUSE_PASSWORD",
	"CLICKHOUSE_MAX_OPEN_CONNS",
	"CODE_LENGTH",
	"CACHE_TTL",
	"DEDUP_TTL",
	"PRODUCER_BUFFER",
	"PRODUCER_BATCH",
	"PRODUCER_FLUSH_INTERVAL",
	"CONSUMER_BATCH",
	"CONSUMER_FLUSH_INTERVAL",
	"RATE_LIMIT_RPS",
	"RATE_LIMIT_BURST",
	"SHUTDOWN_TIMEOUT",
	"LOG_LEVEL",
	"METRICS_ADDR",
}

const testIPHashKey = "0123456789abcdef0123456789abcdef"

func testDatabaseURL(user, pass, host, database string) string {
	return (&url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(user, pass),
		Host:   host,
		Path:   "/" + database,
	}).String() + "?sslmode=disable"
}

func resetEnv(t *testing.T) {
	t.Helper()
	for _, name := range allEnvVars {
		t.Setenv(name, "")
	}
}

func setRequired(t *testing.T) {
	t.Helper()
	t.Setenv("API_KEY", "test-api-key")
	t.Setenv("DATABASE_URL", "postgres://shortlink:shortlink@localhost:5432/shortlink?sslmode=disable")
	t.Setenv("IP_HASH_KEY", testIPHashKey)
}

func TestLoadDefaults(t *testing.T) {
	resetEnv(t)
	setRequired(t)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	want := Config{
		HTTPAddr:               ":8080",
		PublicBaseURL:          "http://localhost:8080",
		APIKey:                 "test-api-key",
		IPHashKey:              testIPHashKey,
		TrustProxy:             false,
		DatabaseURL:            testDatabaseURL("shortlink", "shortlink", "localhost:5432", "shortlink"),
		PGMaxConns:             4 * runtime.GOMAXPROCS(0),
		PGMinConns:             2,
		RedisAddr:              "localhost:6379",
		RedisPassword:          "",
		RedisPoolSize:          20,
		KafkaBrokers:           []string{"localhost:29092"},
		KafkaTopicClicks:       "link.clicks",
		KafkaConsumerGroup:     "shortlink-analytics",
		ClickHouseAddrs:        []string{"localhost:9000"},
		ClickHouseDB:           "analytics",
		ClickHouseUser:         "default",
		ClickHousePassword:     "",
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
		LogLevel:               "info",
		MetricsAddr:            ":9091",
	}
	if !reflect.DeepEqual(cfg, want) {
		t.Fatalf("Load() = %#v, want %#v", cfg, want)
	}
}

func TestLoadAllValues(t *testing.T) {
	resetEnv(t)
	t.Setenv("HTTP_ADDR", ":8081")
	t.Setenv("PUBLIC_BASE_URL", "https://short.example")
	t.Setenv("API_KEY", "api-secret")
	t.Setenv("IP_HASH_KEY", "abcdefghijklmnopqrstuvwxyz123456")
	t.Setenv("TRUST_PROXY", "true")
	t.Setenv("DATABASE_URL", testDatabaseURL("user", "pass", "db:5432", "app"))
	t.Setenv("PG_MAX_CONNS", "48")
	t.Setenv("PG_MIN_CONNS", "6")
	t.Setenv("REDIS_ADDR", "redis:6380")
	t.Setenv("REDIS_PASSWORD", "redis-secret")
	t.Setenv("REDIS_POOL_SIZE", "32")
	t.Setenv("KAFKA_BROKERS", "kafka-1:9092, kafka-2:9092")
	t.Setenv("KAFKA_TOPIC_CLICKS", "clicks.test")
	t.Setenv("KAFKA_CONSUMER_GROUP", "group.test")
	t.Setenv("CLICKHOUSE_ADDRS", "ch-1:9000, ch-2:9000")
	t.Setenv("CLICKHOUSE_DB", "analytics_test")
	t.Setenv("CLICKHOUSE_USER", "analyst")
	t.Setenv("CLICKHOUSE_PASSWORD", "ch-secret")
	t.Setenv("CLICKHOUSE_MAX_OPEN_CONNS", "12")
	t.Setenv("CODE_LENGTH", "9")
	t.Setenv("CACHE_TTL", "2h")
	t.Setenv("DEDUP_TTL", "48h")
	t.Setenv("PRODUCER_BUFFER", "123")
	t.Setenv("PRODUCER_BATCH", "45")
	t.Setenv("PRODUCER_FLUSH_INTERVAL", "250ms")
	t.Setenv("CONSUMER_BATCH", "678")
	t.Setenv("CONSUMER_FLUSH_INTERVAL", "2s")
	t.Setenv("RATE_LIMIT_RPS", "12.5")
	t.Setenv("RATE_LIMIT_BURST", "34")
	t.Setenv("SHUTDOWN_TIMEOUT", "15s")
	t.Setenv("LOG_LEVEL", "debug")
	t.Setenv("METRICS_ADDR", ":9092")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	want := Config{
		HTTPAddr:               ":8081",
		PublicBaseURL:          "https://short.example",
		APIKey:                 "api-secret",
		IPHashKey:              "abcdefghijklmnopqrstuvwxyz123456",
		TrustProxy:             true,
		DatabaseURL:            testDatabaseURL("user", "pass", "db:5432", "app"),
		PGMaxConns:             48,
		PGMinConns:             6,
		RedisAddr:              "redis:6380",
		RedisPassword:          "redis-secret",
		RedisPoolSize:          32,
		KafkaBrokers:           []string{"kafka-1:9092", "kafka-2:9092"},
		KafkaTopicClicks:       "clicks.test",
		KafkaConsumerGroup:     "group.test",
		ClickHouseAddrs:        []string{"ch-1:9000", "ch-2:9000"},
		ClickHouseDB:           "analytics_test",
		ClickHouseUser:         "analyst",
		ClickHousePassword:     "ch-secret",
		ClickHouseMaxOpenConns: 12,
		CodeLength:             9,
		CacheTTL:               2 * time.Hour,
		DedupTTL:               48 * time.Hour,
		ProducerBuffer:         123,
		ProducerBatch:          45,
		ProducerFlushInterval:  250 * time.Millisecond,
		ConsumerBatch:          678,
		ConsumerFlushInterval:  2 * time.Second,
		RateLimitRPS:           12.5,
		RateLimitBurst:         34,
		ShutdownTimeout:        15 * time.Second,
		LogLevel:               "debug",
		MetricsAddr:            ":9092",
	}
	if !reflect.DeepEqual(cfg, want) {
		t.Fatalf("Load() = %#v, want %#v", cfg, want)
	}
}

func TestLoadCodeLengthRange(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		want    int
		wantErr bool
	}{
		{name: "lower bound", value: "5", want: 5},
		{name: "upper bound", value: "10", want: 10},
		{name: "below lower bound", value: "4", wantErr: true},
		{name: "above upper bound", value: "11", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resetEnv(t)
			setRequired(t)
			t.Setenv("CODE_LENGTH", tt.value)

			cfg, err := Load()
			if tt.wantErr {
				if err == nil {
					t.Fatalf("Load() error = nil, want CODE_LENGTH range error")
				}
				if !strings.Contains(err.Error(), "CODE_LENGTH must be between 5 and 10") {
					t.Fatalf("Load() error = %q, want CODE_LENGTH range error", err)
				}
				return
			}

			if err != nil {
				t.Fatalf("Load() error = %v", err)
			}
			if cfg.CodeLength != tt.want {
				t.Fatalf("CodeLength = %d, want %d", cfg.CodeLength, tt.want)
			}
		})
	}
}

func TestLoadPoolSettingsValidation(t *testing.T) {
	tests := []struct {
		name    string
		env     map[string]string
		wantErr string
		want    Config
	}{
		{
			name: "pg max lower bound",
			env:  map[string]string{"PG_MAX_CONNS": "1", "PG_MIN_CONNS": "1"},
			want: Config{PGMaxConns: 1, PGMinConns: 1},
		},
		{
			name: "pg min zero is allowed",
			env:  map[string]string{"PG_MAX_CONNS": "5", "PG_MIN_CONNS": "0"},
			want: Config{PGMaxConns: 5, PGMinConns: 0},
		},
		{
			name: "pg min equals max",
			env:  map[string]string{"PG_MAX_CONNS": "5", "PG_MIN_CONNS": "5"},
			want: Config{PGMaxConns: 5, PGMinConns: 5},
		},
		{
			name:    "pg max zero",
			env:     map[string]string{"PG_MAX_CONNS": "0"},
			wantErr: "PG_MAX_CONNS must be at least 1",
		},
		{
			name:    "pg max negative",
			env:     map[string]string{"PG_MAX_CONNS": "-1"},
			wantErr: "PG_MAX_CONNS must be at least 1",
		},
		{
			name:    "pg min negative",
			env:     map[string]string{"PG_MIN_CONNS": "-1"},
			wantErr: "PG_MIN_CONNS must be non-negative",
		},
		{
			name:    "pg min greater than max",
			env:     map[string]string{"PG_MAX_CONNS": "4", "PG_MIN_CONNS": "5"},
			wantErr: "PG_MIN_CONNS must be less than or equal to PG_MAX_CONNS",
		},
		{
			name:    "redis pool zero",
			env:     map[string]string{"REDIS_POOL_SIZE": "0"},
			wantErr: "REDIS_POOL_SIZE must be at least 1",
		},
		{
			name:    "redis pool negative",
			env:     map[string]string{"REDIS_POOL_SIZE": "-1"},
			wantErr: "REDIS_POOL_SIZE must be at least 1",
		},
		{
			name:    "clickhouse max open conns zero",
			env:     map[string]string{"CLICKHOUSE_MAX_OPEN_CONNS": "0"},
			wantErr: "CLICKHOUSE_MAX_OPEN_CONNS must be at least 1",
		},
		{
			name:    "clickhouse max open conns negative",
			env:     map[string]string{"CLICKHOUSE_MAX_OPEN_CONNS": "-1"},
			wantErr: "CLICKHOUSE_MAX_OPEN_CONNS must be at least 1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resetEnv(t)
			setRequired(t)
			for name, value := range tt.env {
				t.Setenv(name, value)
			}

			cfg, err := Load()
			if tt.wantErr != "" {
				if err == nil {
					t.Fatalf("Load() error = nil, want %q", tt.wantErr)
				}
				if !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("Load() error = %q, want %q", err, tt.wantErr)
				}
				return
			}

			if err != nil {
				t.Fatalf("Load() error = %v", err)
			}
			if cfg.PGMaxConns != tt.want.PGMaxConns {
				t.Fatalf("PGMaxConns = %d, want %d", cfg.PGMaxConns, tt.want.PGMaxConns)
			}
			if cfg.PGMinConns != tt.want.PGMinConns {
				t.Fatalf("PGMinConns = %d, want %d", cfg.PGMinConns, tt.want.PGMinConns)
			}
		})
	}
}

func TestLoadMissingRequired(t *testing.T) {
	t.Run("all", func(t *testing.T) {
		resetEnv(t)

		_, err := Load()
		if err == nil {
			t.Fatal("Load() error = nil, want missing required env")
		}
		want := "config: missing required env: API_KEY, DATABASE_URL, IP_HASH_KEY"
		if err.Error() != want {
			t.Fatalf("Load() error = %q, want %q", err, want)
		}
	})

	for _, name := range []string{"API_KEY", "DATABASE_URL", "IP_HASH_KEY"} {
		t.Run(name, func(t *testing.T) {
			resetEnv(t)
			setRequired(t)
			t.Setenv(name, "")

			_, err := Load()
			if err == nil {
				t.Fatalf("Load() error = nil, want missing %s", name)
			}
			want := "config: missing required env: " + name
			if err.Error() != want {
				t.Fatalf("Load() error = %q, want %q", err, want)
			}
		})
	}
}

func TestLoadShortIPHashKey(t *testing.T) {
	resetEnv(t)
	t.Setenv("API_KEY", "test-api-key")
	t.Setenv("DATABASE_URL", "postgres://shortlink:shortlink@localhost:5432/shortlink")
	t.Setenv("IP_HASH_KEY", strings.Repeat("x", 31))

	_, err := Load()
	if err == nil {
		t.Fatal("Load() error = nil, want short IP_HASH_KEY error")
	}
	want := "config: IP_HASH_KEY must be at least 32 bytes"
	if err.Error() != want {
		t.Fatalf("Load() error = %q, want %q", err, want)
	}
}

func TestLoadParseErrors(t *testing.T) {
	tests := []struct {
		name  string
		value string
	}{
		{name: "CACHE_TTL", value: "not-a-duration"},
		{name: "CODE_LENGTH", value: "not-an-int"},
		{name: "RATE_LIMIT_RPS", value: "not-a-float"},
		{name: "TRUST_PROXY", value: "not-a-bool"},
		{name: "DEDUP_TTL", value: "not-a-duration"},
		{name: "PG_MAX_CONNS", value: "not-an-int"},
		{name: "PG_MIN_CONNS", value: "not-an-int"},
		{name: "REDIS_POOL_SIZE", value: "not-an-int"},
		{name: "CLICKHOUSE_MAX_OPEN_CONNS", value: "not-an-int"},
		{name: "PRODUCER_BUFFER", value: "not-an-int"},
		{name: "PRODUCER_BATCH", value: "not-an-int"},
		{name: "PRODUCER_FLUSH_INTERVAL", value: "not-a-duration"},
		{name: "CONSUMER_BATCH", value: "not-an-int"},
		{name: "CONSUMER_FLUSH_INTERVAL", value: "not-a-duration"},
		{name: "RATE_LIMIT_BURST", value: "not-an-int"},
		{name: "SHUTDOWN_TIMEOUT", value: "not-a-duration"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resetEnv(t)
			setRequired(t)
			t.Setenv(tt.name, tt.value)

			_, err := Load()
			if err == nil {
				t.Fatalf("Load() error = nil, want parse error for %s", tt.name)
			}
			if !strings.HasPrefix(err.Error(), "config: ") {
				t.Fatalf("Load() error = %q, want config prefix", err)
			}
			if !strings.Contains(err.Error(), tt.name+":") {
				t.Fatalf("Load() error = %q, want variable name %s", err, tt.name)
			}
		})
	}
}

func TestLoadMultipleErrors(t *testing.T) {
	resetEnv(t)
	t.Setenv("IP_HASH_KEY", strings.Repeat("i", 31))
	t.Setenv("CACHE_TTL", "not-a-duration")
	t.Setenv("CODE_LENGTH", "not-an-int")
	t.Setenv("TRUST_PROXY", "not-a-bool")
	t.Setenv("PG_MAX_CONNS", "0")
	t.Setenv("REDIS_POOL_SIZE", "0")

	_, err := Load()
	if err == nil {
		t.Fatal("Load() error = nil, want multiple errors")
	}

	message := err.Error()
	prefix := "config: missing required env: API_KEY, DATABASE_URL"
	if !strings.HasPrefix(message, prefix) {
		t.Fatalf("Load() error = %q, want prefix %q", message, prefix)
	}
	for _, part := range []string{
		"IP_HASH_KEY must be at least 32 bytes",
		"CACHE_TTL:",
		"CODE_LENGTH:",
		"TRUST_PROXY:",
		"PG_MAX_CONNS must be at least 1",
		"REDIS_POOL_SIZE must be at least 1",
	} {
		if !strings.Contains(message, part) {
			t.Fatalf("Load() error = %q, want %q", message, part)
		}
	}
}

func TestLoadCSVWithSpaces(t *testing.T) {
	resetEnv(t)
	setRequired(t)
	t.Setenv("KAFKA_BROKERS", " kafka-1:9092, , kafka-2:9092 , ")
	t.Setenv("CLICKHOUSE_ADDRS", " ch-1:9000,ch-2:9000 , ")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if want := []string{"kafka-1:9092", "kafka-2:9092"}; !reflect.DeepEqual(cfg.KafkaBrokers, want) {
		t.Fatalf("KafkaBrokers = %#v, want %#v", cfg.KafkaBrokers, want)
	}
	if want := []string{"ch-1:9000", "ch-2:9000"}; !reflect.DeepEqual(cfg.ClickHouseAddrs, want) {
		t.Fatalf("ClickHouseAddrs = %#v, want %#v", cfg.ClickHouseAddrs, want)
	}
}

func TestLoadUnknownLogLevelIsAccepted(t *testing.T) {
	resetEnv(t)
	setRequired(t)
	t.Setenv("LOG_LEVEL", "verbose")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.LogLevel != "verbose" {
		t.Fatalf("LogLevel = %q, want verbose", cfg.LogLevel)
	}
}

func TestLoadDoesNotExposeSecretsInError(t *testing.T) {
	const (
		apiKey    = "api-secret-value"
		ipHashKey = "short-ip-secret-31-bytes-value"
	)
	databaseURL := testDatabaseURL("user", "db-secret", "localhost:5432", "app")

	resetEnv(t)
	t.Setenv("API_KEY", apiKey)
	t.Setenv("DATABASE_URL", databaseURL)
	t.Setenv("IP_HASH_KEY", ipHashKey)

	_, err := Load()
	if err == nil {
		t.Fatal("Load() error = nil, want short IP_HASH_KEY error")
	}
	for _, secret := range []string{apiKey, databaseURL, ipHashKey} {
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("Load() error exposes secret %q: %q", secret, err)
		}
	}
}

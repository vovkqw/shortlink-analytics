package redisx

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/logging"
)

func TestNewConfiguresPoolSize(t *testing.T) {
	tests := []struct {
		name string
		opts []Option
		want int
	}{
		{name: "default", want: 20},
		{name: "custom", opts: []Option{WithPoolSize(50)}, want: 50},
		{name: "zero ignored", opts: []Option{WithPoolSize(0)}, want: 20},
		{name: "negative ignored", opts: []Option{WithPoolSize(-1)}, want: 20},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, err := New("127.0.0.1:1", "", tt.opts...)
			if err != nil {
				t.Fatalf("New() error = %v", err)
			}
			t.Cleanup(func() {
				_ = client.Close()
			})

			if got := client.Options().PoolSize; got != tt.want {
				t.Fatalf("PoolSize = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestNewDisablesGoRedisTextLogs(t *testing.T) {
	stderrFile, err := os.CreateTemp(t.TempDir(), "redis-stderr-*")
	if err != nil {
		t.Fatalf("create temp stderr: %v", err)
	}
	t.Cleanup(func() {
		_ = stderrFile.Close()
		logging.Disable()
	})

	oldStderr := os.Stderr
	os.Stderr = stderrFile
	t.Cleanup(func() {
		os.Stderr = oldStderr
	})

	// Ensure go-redis has a default stderr logger before New disables it.
	logging.Enable()

	client, err := New("127.0.0.1:1", "")
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// The command fails and would produce plain-text go-redis logs on stderr.
	_ = client.Get(ctx, "missing").Err()

	if err := stderrFile.Sync(); err != nil {
		t.Fatalf("sync stderr file: %v", err)
	}
	output, err := os.ReadFile(stderrFile.Name())
	if err != nil {
		t.Fatalf("read stderr file: %v", err)
	}
	if strings.Contains(string(output), "redis:") {
		t.Fatalf("go-redis wrote text logs to stderr: %q", string(output))
	}
}

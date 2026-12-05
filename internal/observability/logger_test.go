package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
)

func TestNewWritesJSONWithServiceAndVersion(t *testing.T) {
	var buf bytes.Buffer

	logger := newWithWriter("info", "api", "v0.1.0-test", &buf)
	logger.Info("server started", "addr", ":8080")

	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("log entry is not valid JSON: %v; output: %q", err, buf.String())
	}

	if got := entry["service"]; got != "api" {
		t.Fatalf("service = %v, want api", got)
	}
	if got := entry["version"]; got != "v0.1.0-test" {
		t.Fatalf("version = %v, want v0.1.0-test", got)
	}
	if got := entry["msg"]; got != "server started" {
		t.Fatalf("msg = %v, want server started", got)
	}
	if got := entry["addr"]; got != ":8080" {
		t.Fatalf("addr = %v, want :8080", got)
	}
}

func TestNewLevelFiltering(t *testing.T) {
	tests := []struct {
		level     string
		debugSeen bool
		infoSeen  bool
	}{
		{level: "debug", debugSeen: true, infoSeen: true},
		{level: "info", debugSeen: false, infoSeen: true},
		{level: "warn", debugSeen: false, infoSeen: false},
		{level: "error", debugSeen: false, infoSeen: false},
		{level: "unknown", debugSeen: false, infoSeen: true},
		{level: "", debugSeen: false, infoSeen: true},
	}

	for _, tt := range tests {
		t.Run(tt.level, func(t *testing.T) {
			var buf bytes.Buffer

			logger := newWithWriter(tt.level, "api", "dev", &buf)
			logger.Debug("debug message")
			logger.Info("info message")

			gotDebug := strings.Contains(buf.String(), `"msg":"debug message"`)
			if gotDebug != tt.debugSeen {
				t.Fatalf("debug message present = %v, want %v; output: %q", gotDebug, tt.debugSeen, buf.String())
			}

			gotInfo := strings.Contains(buf.String(), `"msg":"info message"`)
			if gotInfo != tt.infoSeen {
				t.Fatalf("info message present = %v, want %v; output: %q", gotInfo, tt.infoSeen, buf.String())
			}
		})
	}
}

func TestNewHandlerOptions(t *testing.T) {
	var buf bytes.Buffer

	logger := newWithWriter("info", "api", "dev", &buf)
	logger.LogAttrs(context.Background(), slog.LevelInfo, "check")

	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("log entry is not valid JSON: %v", err)
	}
	if _, ok := entry["source"]; ok {
		t.Fatalf("source must be disabled, got %v", entry["source"])
	}
}

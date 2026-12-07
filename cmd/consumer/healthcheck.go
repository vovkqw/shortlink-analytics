package main

import (
	"context"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/vovkqw/shortlink-analytics/internal/consumer"
)

const healthcheckTimeout = 3 * time.Second

func wantsHealthcheck(args []string) bool {
	for _, arg := range args[1:] {
		if arg == "-health" {
			return true
		}
	}
	return false
}

func runHealthcheck(addrEnv, defaultAddr string) int {
	addr := os.Getenv(addrEnv)
	if addr == "" {
		addr = defaultAddr
	}
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return 1
	}

	ctx, cancel := context.WithTimeout(context.Background(), healthcheckTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:"+port+"/healthz", nil) //nolint:gosec // health probe targets fixed loopback URL
	if err != nil {
		return 1
	}
	client := &http.Client{Timeout: healthcheckTimeout}
	resp, err := client.Do(req) //nolint:gosec // health probe targets fixed loopback URL
	if err != nil {
		return 1
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	if resp.StatusCode == http.StatusOK {
		return 0
	}
	return 1
}

func consumerHealthz(svc *consumer.Consumer) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if svc.Healthy() {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"ok"}`))
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"status":"unavailable"}`))
	}
}

package api

import (
	"net"
	"net/http"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

const (
	rateLimitJanitorInterval = 10 * time.Minute
	rateLimitEntryTTL        = 30 * time.Minute
)

// RateLimitMetrics receives rate limit counters.
type RateLimitMetrics interface {
	RateLimited(route string)
}

type rateLimitEntry struct {
	limiter  *rate.Limiter
	lastSeen time.Time
}

// RateLimiter limits requests per client IP.
type RateLimiter struct {
	mu       sync.Mutex
	entries  map[string]*rateLimitEntry
	rps      float64
	burst    int
	route    string
	metrics  RateLimitMetrics
	stop     chan struct{}
	once     sync.Once
	disabled bool
}

// NewRateLimiter returns a per-IP rate limiter. A non-positive rps disables it.
func NewRateLimiter(rps float64, burst int, route string, metrics RateLimitMetrics) *RateLimiter {
	if rps <= 0 {
		return &RateLimiter{
			route:    route,
			metrics:  metrics,
			disabled: true,
		}
	}
	if burst <= 0 {
		burst = 1
	}

	limiter := &RateLimiter{
		entries: make(map[string]*rateLimitEntry),
		rps:     rps,
		burst:   burst,
		route:   route,
		metrics: metrics,
		stop:    make(chan struct{}),
	}
	go limiter.janitor()
	return limiter
}

// Middleware applies the rate limit to the next handler.
func (l *RateLimiter) Middleware(next http.Handler) http.Handler {
	if l.disabled {
		return next
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ip := remoteIP(r)
		now := time.Now()

		l.mu.Lock()
		entry, ok := l.entries[ip]
		if !ok {
			entry = &rateLimitEntry{
				limiter: rate.NewLimiter(rate.Limit(l.rps), l.burst),
			}
			l.entries[ip] = entry
		}
		entry.lastSeen = now
		allowed := entry.limiter.Allow()
		l.mu.Unlock()

		if !allowed {
			if l.metrics != nil {
				l.metrics.RateLimited(l.route)
			}
			w.Header().Set("Retry-After", "1")
			WriteProblem(w, r, http.StatusTooManyRequests, "too many requests", "too many requests")
			return
		}

		next.ServeHTTP(w, r)
	})
}

// Close stops the janitor goroutine. It is safe to call repeatedly.
func (l *RateLimiter) Close() {
	l.once.Do(func() {
		if !l.disabled && l.stop != nil {
			close(l.stop)
		}
	})
}

func (l *RateLimiter) janitor() {
	ticker := time.NewTicker(rateLimitJanitorInterval)
	defer ticker.Stop()

	for {
		select {
		case now := <-ticker.C:
			l.cleanup(now)
		case <-l.stop:
			return
		}
	}
}

func (l *RateLimiter) cleanup(now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()

	for ip, entry := range l.entries {
		if now.Sub(entry.lastSeen) > rateLimitEntryTTL {
			delete(l.entries, ip)
		}
	}
}

func remoteIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

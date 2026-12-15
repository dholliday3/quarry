package api

import (
	"math"
	"sync"
	"time"
)

// rateLimiter is a token bucket per API token, in this server's memory:
// each holds up to a minute's requests and refills at perMinute a minute.
// It is a guard against one runaway client, not real rate limiting: each
// server counts on its own and forgets on restart. Put a proxy in front
// for more.
type rateLimiter struct {
	perMinute float64
	now       func() time.Time

	mu      sync.Mutex
	buckets map[string]*bucket
	swept   time.Time
}

type bucket struct {
	tokens float64
	at     time.Time
}

// newRateLimiter returns nil, which allows everything, for 0.
func newRateLimiter(perMinute int) *rateLimiter {
	if perMinute <= 0 {
		return nil
	}
	return &rateLimiter{perMinute: float64(perMinute), now: time.Now, buckets: map[string]*bucket{}}
}

// allow takes one request from key's bucket. When it is empty, it says
// how long until the next request would be allowed.
func (l *rateLimiter) allow(key string) (bool, time.Duration) {
	if l == nil {
		return true, 0
	}
	now := l.now()
	perSec := l.perMinute / 60
	l.mu.Lock()
	defer l.mu.Unlock()
	if now.Sub(l.swept) > time.Minute {
		// A bucket idle for a minute is full again: forget it.
		for k, b := range l.buckets {
			if now.Sub(b.at) > time.Minute {
				delete(l.buckets, k)
			}
		}
		l.swept = now
	}
	b, ok := l.buckets[key]
	if !ok {
		b = &bucket{tokens: l.perMinute, at: now}
		l.buckets[key] = b
	}
	b.tokens = math.Min(l.perMinute, b.tokens+now.Sub(b.at).Seconds()*perSec)
	b.at = now
	if b.tokens >= 1 {
		b.tokens--
		return true, 0
	}
	return false, time.Duration((1 - b.tokens) / perSec * float64(time.Second))
}

// rateLimited is the answer to a request over its token's limit.
func rateLimited(code, what string, wait time.Duration) *apiError {
	e := newError(429, code, "too many "+what+" with this token; try again shortly")
	e.retryAfter = wait
	return e
}

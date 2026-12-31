package gateway

import (
	"sync"
	"time"
)

type bucket struct {
	tokens  float64
	updated time.Time
	active  int
}
type Limiter struct {
	mu          sync.Mutex
	tenants     map[string]*bucket
	Rate, Burst float64
	Concurrent  int
}

func NewLimiter(rate, burst float64, concurrent int) *Limiter {
	return &Limiter{tenants: map[string]*bucket{}, Rate: rate, Burst: burst, Concurrent: concurrent}
}

// Acquire reserves event tokens and one concurrent request slot.
func (l *Limiter) Acquire(tenant string, n int) (func(), bool) {
	return l.AcquirePolicy(tenant, n, l.Rate, l.Burst)
}
func (l *Limiter) AcquirePolicy(tenant string, n int, rate, burst float64) (func(), bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	b := l.tenants[tenant]
	if b == nil {
		b = &bucket{tokens: burst, updated: now}
		l.tenants[tenant] = b
	}
	b.tokens += now.Sub(b.updated).Seconds() * rate
	if b.tokens > burst {
		b.tokens = burst
	}
	b.updated = now
	if b.active >= l.Concurrent || float64(n) > b.tokens {
		return nil, false
	}
	b.tokens -= float64(n)
	b.active++
	return func() { l.mu.Lock(); b.active--; l.mu.Unlock() }, true
}

// Begin bounds concurrent decoding before request bodies are allocated.
func (l *Limiter) Begin(tenant string) (func(), bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	b := l.tenants[tenant]
	if b == nil {
		b = &bucket{tokens: l.Burst, updated: time.Now()}
		l.tenants[tenant] = b
	}
	if b.active >= l.Concurrent {
		return nil, false
	}
	b.active++
	return func() { l.mu.Lock(); b.active--; l.mu.Unlock() }, true
}
func (l *Limiter) Charge(tenant string, n int, rate, burst float64) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	b := l.tenants[tenant]
	if b == nil {
		return false
	}
	now := time.Now()
	b.tokens = min(burst, b.tokens+now.Sub(b.updated).Seconds()*rate)
	b.updated = now
	if float64(n) > b.tokens {
		return false
	}
	b.tokens -= float64(n)
	return true
}

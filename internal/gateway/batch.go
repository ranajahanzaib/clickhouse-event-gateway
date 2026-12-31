package gateway

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"sync"
	"sync/atomic"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
)

var ErrCapacity = errors.New("ingestion capacity exhausted")

type Inserter interface {
	Insert(context.Context, []Record) error
}
type job struct {
	rows   []Record
	bytes  int
	done   chan error
	tenant string
	key    string
}
type Batcher struct {
	ctx                                      context.Context
	cancel                                   context.CancelFunc
	done                                     chan struct{}
	tenantByteLimit                          int
	arrivals                                 atomic.Int64
	lastArrivals                             int64
	lastSample                               time.Time
	adaptive                                 bool
	target                                   int
	samples, consecutive                     int
	openUntil                                time.Time
	probing                                  bool
	inserts, failures, inserted, insertNanos atomic.Int64
	db                                       Inserter
	mu                                       sync.Mutex
	queues                                   map[string][]job
	order                                    []string
	changed                                  chan struct{}
	flush                                    chan struct{}
	tenantBytes                              map[string]int
	flushBytes                               int
	closed                                   bool
	bytes, rows                              int
	tenants                                  map[string]int
	maxBytes, maxRows, tenantRows, flushRows int
	interval                                 time.Duration
	wg                                       sync.WaitGroup
}

func NewBatcher(db Inserter, workers, maxRows, maxBytes, tenantRows, flushRows int, interval time.Duration) *Batcher {
	ctx, cancel := context.WithCancel(context.Background())
	b := &Batcher{ctx: ctx, cancel: cancel, done: make(chan struct{}), db: db, queues: make(map[string][]job), changed: make(chan struct{}), flush: make(chan struct{}), tenantBytes: make(map[string]int), flushBytes: 8 << 20, tenantByteLimit: max(1, maxBytes/4), lastSample: time.Now(), tenants: map[string]int{}, maxRows: maxRows, maxBytes: maxBytes, tenantRows: tenantRows, flushRows: flushRows, interval: interval, target: flushRows}
	for i := 0; i < workers; i++ {
		b.wg.Add(1)
		go b.worker()
	}
	go func() { b.wg.Wait(); cancel(); close(b.done) }()
	return b
}
func (b *Batcher) Submit(ctx context.Context, rows []Record, size int) error {
	return b.SubmitKey(ctx, rows, size, "")
}
func (b *Batcher) SubmitKey(ctx context.Context, rows []Record, size int, key string) error {
	if len(rows) == 0 {
		return nil
	}
	tenant := rows[0].Tenant
	j := job{rows: rows, bytes: size, done: make(chan error, 1), tenant: tenant, key: key}
	b.mu.Lock()
	if b.closed || b.rows+len(rows) > b.maxRows || b.bytes+size > b.maxBytes || b.tenants[tenant]+len(rows) > b.tenantRows {
		b.mu.Unlock()
		return ErrCapacity
	}
	if b.tenantBytes[tenant]+size > b.tenantByteLimit {
		b.mu.Unlock()
		return ErrCapacity
	}
	if len(b.queues[tenant]) == 0 {
		b.order = append(b.order, tenant)
	}
	b.queues[tenant] = append(b.queues[tenant], j)
	b.arrivals.Add(int64(len(rows)))
	b.rows += len(rows)
	b.bytes += size
	b.tenants[tenant] += len(rows)
	b.tenantBytes[tenant] += size
	close(b.changed)
	b.changed = make(chan struct{})
	b.mu.Unlock()
	select {
	case err := <-j.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (b *Batcher) worker() {
	defer b.wg.Done()
	var pending *job
	for {
		var first job
		if pending != nil {
			first = *pending
			pending = nil
		} else {
			var ok bool
			first, ok = b.take(nil)
			if !ok {
				return
			}
		}
		jobs := []job{first}
		rows := append([]Record(nil), first.rows...)
		timer := time.NewTimer(b.interval)
		b.mu.Lock()
		target := b.target
		flushBytes := b.flushBytes
		flush := b.flush
		b.mu.Unlock()
		totalBytes := first.bytes
	collect:
		for first.key == "" && len(rows) < target && totalBytes < flushBytes {
			j, ok := b.takeUntil(timer.C, flush)
			if !ok {
				break
			}
			if j.key != "" || len(rows)+len(j.rows) > target || totalBytes+j.bytes > flushBytes {
				pending = &j
				break collect
			}
			jobs = append(jobs, j)
			rows = append(rows, j.rows...)
			totalBytes += j.bytes
		}
		timer.Stop()
		ctx, cancel := context.WithTimeout(b.ctx, 30*time.Second)
		ctx = ch.Context(ctx, ch.WithSettings(ch.Settings{"insert_deduplicate": 0}))
		if first.key != "" {
			hash := fmt.Sprintf("%x", sha256.Sum256([]byte(first.tenant+"\x00"+first.key)))
			ctx = ch.Context(ctx, ch.WithSettings(ch.Settings{"insert_deduplication_token": hash, "insert_deduplicate": 1, "deduplicate_blocks_in_dependent_materialized_views": 1}))
		}
		start := time.Now()
		var err error
		if b.allowInsert() {
			err = b.insert(ctx, rows, first.key != "")
			b.recordInsert(err, time.Since(start))
		} else {
			err = ErrUnavailable
		}
		b.inserts.Add(1)
		b.insertNanos.Add(time.Since(start).Nanoseconds())
		if err != nil {
			b.failures.Add(1)
		} else {
			b.inserted.Add(int64(len(rows)))
		}
		cancel()
		b.mu.Lock()
		for _, j := range jobs {
			b.rows -= len(j.rows)
			b.bytes -= j.bytes
			b.tenantBytes[j.tenant] -= j.bytes
			b.tenants[j.tenant] -= len(j.rows)
			if b.tenants[j.tenant] == 0 {
				delete(b.tenants, j.tenant)
				delete(b.tenantBytes, j.tenant)
			}
			j.done <- err
		}
		b.mu.Unlock()
	}
}
func (b *Batcher) Close() { _ = b.CloseContext(context.Background()) }
func (b *Batcher) CloseContext(ctx context.Context) error {
	b.mu.Lock()
	if !b.closed {
		b.closed = true
		close(b.changed)
	}
	b.mu.Unlock()
	select {
	case <-b.done:
		return nil
	case <-ctx.Done():
		b.cancel()
		return ctx.Err()
	}
}

type BatchStats struct {
	Rows, Bytes                              int
	Inserts, Failures, Inserted, InsertNanos int64
}

func (b *Batcher) Stats() BatchStats {
	b.mu.Lock()
	defer b.mu.Unlock()
	return BatchStats{b.rows, b.bytes, b.inserts.Load(), b.failures.Load(), b.inserted.Load(), b.insertNanos.Load()}
}

var ErrUnavailable = errors.New("database circuit open")

func (b *Batcher) EnableAdaptive() { b.mu.Lock(); b.adaptive = true; b.mu.Unlock() }
func (b *Batcher) allowInsert() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.openUntil.IsZero() {
		return true
	}
	if time.Now().Before(b.openUntil) || b.probing {
		return false
	}
	b.probing = true
	return true
}
func (b *Batcher) recordInsert(err error, latency time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err != nil {
		b.consecutive++
		if b.consecutive >= 5 || b.probing {
			b.openUntil = time.Now().Add(2 * time.Second)
		}
		b.probing = false
	} else {
		b.consecutive = 0
		b.openUntil = time.Time{}
		b.probing = false
	}
	if !b.adaptive {
		return
	}
	b.samples++
	if b.samples%20 != 0 {
		return
	}
	// Adjust in small steps with separate high and low occupancy thresholds.
	now := time.Now()
	elapsed := now.Sub(b.lastSample).Seconds()
	rate := float64(b.arrivals.Load()-b.lastArrivals) / max(elapsed, 0.001)
	b.lastSample = now
	b.lastArrivals = b.arrivals.Load()
	occupancy := max(float64(b.rows)/float64(b.maxRows), float64(b.bytes)/float64(b.maxBytes))
	if err != nil || latency > time.Second {
		b.target = max(1, b.target-b.target/4)
	} else if occupancy > .5 || rate > float64(b.target)*20 {
		b.target = min(b.flushRows, b.target+max(1, b.target/4))
	} else if occupancy < .1 {
		b.target = max(1, b.target-max(1, b.target/10))
	}
}

// take rotates among tenants with queued work. A nil deadline waits until work or shutdown.
func (b *Batcher) take(deadline <-chan time.Time) (job, bool) { return b.takeUntil(deadline, nil) }
func (b *Batcher) takeUntil(deadline <-chan time.Time, flush <-chan struct{}) (job, bool) {
	for {
		select {
		case <-flush:
			return job{}, false
		case <-deadline:
			return job{}, false
		default:
		}
		b.mu.Lock()
		if len(b.order) > 0 {
			tenant := b.order[0]
			b.order = b.order[1:]
			q := b.queues[tenant]
			j := q[0]
			q[0] = job{}
			q = q[1:]
			if len(q) > 0 {
				b.queues[tenant] = q
				b.order = append(b.order, tenant)
			} else {
				delete(b.queues, tenant)
			}
			b.mu.Unlock()
			return j, true
		}
		if b.closed {
			b.mu.Unlock()
			return job{}, false
		}
		changed := b.changed
		b.mu.Unlock()
		select {
		case <-changed:
		case <-flush:
			return job{}, false
		case <-deadline:
			return job{}, false
		}
	}
}

// Flush signals workers to insert their current batches without waiting for the timer.
func (b *Batcher) Flush() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	close(b.flush)
	b.flush = make(chan struct{})
}

func (b *Batcher) ConfigureBytes(flush, tenant int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if flush > 0 {
		b.flushBytes = flush
	}
	if tenant > 0 {
		b.tenantByteLimit = tenant
	}
}

// Keyed inserts can be retried within the ClickHouse deduplication window.
func (b *Batcher) insert(ctx context.Context, rows []Record, keyed bool) error {
	for attempt := 0; ; attempt++ {
		err := b.db.Insert(ctx, rows)
		if err == nil || !keyed || attempt >= 2 {
			return err
		}
		var ne net.Error
		if !errors.As(err, &ne) && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
			return err
		}
		delay := time.Duration(50*(1<<attempt)+rand.IntN(50)) * time.Millisecond
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return err
		case <-timer.C:
		}
	}
}

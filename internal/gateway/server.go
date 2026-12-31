package gateway

import (
	"bufio"
	"compress/gzip"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

type Server struct {
	telemetry                telemetry
	AdminToken               string
	DB                       *Database
	Batch                    *Batcher
	Limiter                  *Limiter
	QueryLimiter             *Limiter
	slots                    chan struct{}
	LateWindow, FutureWindow time.Duration
	Meta                     *Metadata
	MetadataPath             string
	Accepted, Rejected       atomic.Int64
}

func reply(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func fail(w http.ResponseWriter, status int, msg string) {
	reply(w, status, map[string]string{"error": msg})
}
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	if s.slots == nil {
		s.slots = make(chan struct{}, 32)
	}
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { reply(w, 200, map[string]string{"status": "ok"}) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, c := context.WithTimeout(r.Context(), time.Second)
		defer c()
		if s.DB.Conn.Ping(ctx) != nil {
			fail(w, 503, "database unavailable")
			return
		}
		reply(w, 200, map[string]string{"status": "ready"})
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		st := s.Batch.Stats()
		fmt.Fprintf(w, "gateway_received_bytes_total %d\ngateway_queries_total %d\ngateway_query_seconds_sum %g\ngateway_storage_poll_errors_total %d\n", s.telemetry.received.Load(), s.telemetry.queries.Load(), float64(s.telemetry.queryNanos.Load())/1e9, s.telemetry.storageErrors.Load())
		if v := s.telemetry.storage.Load(); v != nil {
			fmt.Fprintf(w, "gateway_active_parts %d\ngateway_hot_storage_bytes %d\ngateway_cold_storage_bytes %d\ngateway_oldest_part_date_seconds %d\n", v.Parts, v.HotBytes, v.ColdBytes, v.OldestUnix)
		}

		fmt.Fprintf(w, "gateway_inserted_events_total %d\ngateway_rejected_requests_total %d\ngateway_inflight_events %d\ngateway_inflight_input_bytes %d\ngateway_batches_total %d\ngateway_insert_failures_total %d\ngateway_batch_inserted_events_total %d\ngateway_insert_seconds_sum %g\n", s.Accepted.Load(), s.Rejected.Load(), st.Rows, st.Bytes, st.Inserts, st.Failures, st.Inserted, float64(st.InsertNanos)/1e9)
	})
	if len(s.AdminToken) >= 32 {
		mux.HandleFunc("POST /admin/flush", func(w http.ResponseWriter, r *http.Request) {
			if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+s.AdminToken)) != 1 {
				fail(w, 401, "unauthorized")
				return
			}
			s.Batch.Flush()
			reply(w, 202, map[string]string{"status": "flush requested"})
		})
	}
	mux.HandleFunc("POST /v1/events", s.ingest)
	mux.HandleFunc("POST /v1/events/batch", s.ingest)
	mux.HandleFunc("GET /v1/streams", func(w http.ResponseWriter, r *http.Request) {
		t, ok := s.auth(w, r, "read")
		if !ok {
			return
		}
		out := map[string][]Schema{}
		for k, v := range metadata(r).Schemas {
			if strings.HasPrefix(k, t+"/") && metadata(r).Tenants[t].Allows(strings.TrimPrefix(k, t+"/")) {
				out[strings.TrimPrefix(k, t+"/")] = v
			}
		}
		reply(w, 200, out)
	})
	mux.HandleFunc("GET /v1/streams/{stream}/schema", func(w http.ResponseWriter, r *http.Request) {
		t, ok := s.auth(w, r, "read")
		if !ok {
			return
		}
		if !metadata(r).Tenants[t].Allows(r.PathValue("stream")) {
			fail(w, 403, "stream forbidden")
			return
		}
		v, ok := metadata(r).Schemas[t+"/"+r.PathValue("stream")]
		if !ok {
			fail(w, 404, "stream not found")
			return
		}
		reply(w, 200, v)
	})
	mux.HandleFunc("GET /v1/usage", func(w http.ResponseWriter, r *http.Request) {
		t, ok := s.auth(w, r, "read")
		if !ok {
			return
		}
		release, allowed := s.queryPermit(w, r, t, "")
		if !allowed {
			return
		}
		defer release()
		var n uint64
		ctx, c := context.WithTimeout(r.Context(), 10*time.Second)
		defer c()
		var err error
		if streams := metadata(r).Tenants[t].Streams; len(streams) > 0 {
			err = s.DB.Conn.QueryRow(ctx, "SELECT count() FROM events WHERE tenant=? AND has(?,stream)", t, streams).Scan(&n)
		} else {
			err = s.DB.Conn.QueryRow(ctx, "SELECT count() FROM events WHERE tenant=?", t).Scan(&n)
		}
		if err != nil {
			fail(w, 503, "database unavailable")
			return
		}
		reply(w, 200, map[string]uint64{"stored_events": n})
	})
	mux.HandleFunc("GET /v1/events", s.query)
	mux.HandleFunc("POST /v1/query", s.aggregate)
	mux.HandleFunc("POST /v1/aggregate", s.aggregate)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-Request-ID")
		if len(id) == 0 || len(id) > 64 || strings.ContainsAny(id, "\r\n") {
			id, _ = randomHex(16)
		}
		w.Header().Set("X-Request-ID", id)
		defer func() {
			if v := recover(); v != nil {
				slog.Error("request panic")
				http.Error(w, "internal error", 500)
			}
		}()
		if s.MetadataPath != "" && strings.HasPrefix(r.URL.Path, "/v1/") {
			m, err := Load(s.MetadataPath)
			if err != nil {
				fail(w, 503, "metadata unavailable")
				return
			}
			r = r.WithContext(context.WithValue(r.Context(), metadataKey{}, m))
		} else {
			r = r.WithContext(context.WithValue(r.Context(), metadataKey{}, s.Meta))
		}
		tracked := &responseStatus{httpResponseWriter: w}
		if strings.HasPrefix(r.URL.Path, "/v1/") && r.URL.Path != "/v1/events/batch" && r.Method != "POST" || r.URL.Path == "/v1/query" || r.URL.Path == "/v1/aggregate" {
			start := time.Now()
			defer func() { s.telemetry.queries.Add(1); s.telemetry.queryNanos.Add(time.Since(start).Nanoseconds()) }()
		}
		mux.ServeHTTP(tracked, r)
		if tracked.status >= 400 {
			s.Rejected.Add(1)
		}
	})
}
func (s *Server) auth(w http.ResponseWriter, r *http.Request, scope string) (string, bool) {
	h := r.Header.Get("Authorization")
	if !strings.HasPrefix(h, "Bearer ") {
		fail(w, 401, "bearer token required")
		return "", false
	}
	token := strings.TrimPrefix(h, "Bearer ")
	t, ok := metadata(r).Authenticate(token, scope)
	if !ok {
		_, valid := metadata(r).Authenticate(token, "ingest")
		if !valid {
			_, valid = metadata(r).Authenticate(token, "read")
		}
		if valid {
			fail(w, 403, "insufficient scope")
		} else {
			fail(w, 401, "invalid token")
		}
		return "", false
	}
	return t, true
}
func (s *Server) ingest(w http.ResponseWriter, r *http.Request) {
	tenant, ok := s.auth(w, r, "ingest")
	if !ok {
		return
	}
	if s.Limiter != nil {
		release, ok := s.Limiter.Begin(tenant)
		if !ok {
			w.Header().Set("Retry-After", "1")
			fail(w, 429, "tenant concurrency exceeded")
			return
		}
		defer release()
	}
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	default:
		w.Header().Set("Retry-After", "1")
		fail(w, 503, "request capacity exhausted")
		return
	}
	body := http.MaxBytesReader(w, r.Body, 8<<20)
	var reader io.Reader = body
	if enc := r.Header.Get("Content-Encoding"); enc != "" {
		if enc != "gzip" {
			fail(w, 400, "unsupported encoding")
			return
		}
		g, e := gzip.NewReader(body)
		if e != nil {
			if tooLarge(e) {
				fail(w, 413, "body too large")
				return
			}
			fail(w, 400, "invalid gzip")
			return
		}
		defer g.Close()
		reader = g
	}
	counted := &countReader{r: io.LimitReader(reader, (16<<20)+1)}
	defer func() { s.telemetry.received.Add(int64(counted.n)) }()
	var events []Event
	if strings.Contains(r.Header.Get("Content-Type"), "ndjson") {
		sc := bufio.NewScanner(counted)
		sc.Buffer(make([]byte, 4096), 1<<20)
		for sc.Scan() {
			var ev Event
			if json.Unmarshal(sc.Bytes(), &ev) != nil {
				fail(w, 400, "invalid NDJSON")
				return
			}
			events = append(events, ev)
			if len(events) > 10000 {
				fail(w, 413, "too many events")
				return
			}
		}
		if sc.Err() != nil {
			if tooLarge(sc.Err()) || counted.n > 16<<20 {
				fail(w, 413, "body too large")
				return
			}
			fail(w, 400, "invalid or oversized NDJSON")
			return
		}
	} else {
		b, e := io.ReadAll(counted)
		if tooLarge(e) || counted.n > 16<<20 {
			fail(w, 413, "body too large")
			return
		}
		if e != nil {
			fail(w, 400, "unreadable body")
			return
		}
		if r.URL.Path == "/v1/events/batch" {
			if json.Unmarshal(b, &events) != nil {
				fail(w, 400, "expected event array")
				return
			}
		} else {
			var ev Event
			if json.Unmarshal(b, &ev) != nil {
				fail(w, 400, "invalid event")
				return
			}
			events = []Event{ev}
		}
	}
	if counted.n > 16<<20 {
		fail(w, 413, "body too large")
		return
	}
	if len(events) == 0 || len(events) > 10000 {
		fail(w, 422, "invalid event count")
		return
	}
	rows := make([]Record, 0, len(events))
	for index, ev := range events {
		late := s.LateWindow
		if late <= 0 {
			late = 365 * 24 * time.Hour
		}
		if days := metadata(r).Tenants[tenant].RetentionDays; days > 0 && time.Duration(days)*24*time.Hour < late {
			late = time.Duration(days) * 24 * time.Hour
		}
		future := s.FutureWindow
		if future <= 0 {
			future = 5 * time.Minute
		}
		if err := ev.Validate(time.Now(), late, future); err != nil {
			reply(w, 422, map[string]any{"error": "invalid event", "index": index, "detail": err.Error()})
			return
		}
		if !metadata(r).Tenants[tenant].Allows(ev.Stream) {
			fail(w, 403, "stream forbidden")
			return
		}
		if err := metadata(r).Validate(tenant, ev); err != nil {
			reply(w, 422, map[string]any{"error": "invalid event", "index": index, "detail": err.Error()})
			return
		}
		rows = append(rows, Record{Event: ev, Tenant: tenant})
	}
	if s.Limiter != nil {
		policy := metadata(r).Tenants[tenant]
		rate, burst := s.Limiter.Rate, s.Limiter.Burst
		if policy.IngestRate > 0 {
			rate = policy.IngestRate
		}
		if policy.IngestBurst > 0 {
			burst = policy.IngestBurst
		}
		if !s.Limiter.Charge(tenant, len(rows), rate, burst) {
			w.Header().Set("Retry-After", "1")
			fail(w, 429, "tenant quota exceeded")
			return
		}
	}
	key := r.Header.Get("Idempotency-Key")
	if len(key) > 256 {
		fail(w, 400, "idempotency key too long")
		return
	}
	err := s.Batch.SubmitKey(r.Context(), rows, counted.n, key)
	if err != nil {
		if err == ErrUnavailable {
			w.Header().Set("Retry-After", "2")
			fail(w, 503, "database circuit open")
		} else if err == ErrCapacity {
			w.Header().Set("Retry-After", "1")
			fail(w, 429, err.Error())
		} else {
			fail(w, 503, "insert outcome uncertain; retry may duplicate")
		}
		return
	}
	s.Accepted.Add(int64(len(rows)))
	reply(w, 200, map[string]int{"inserted": len(rows)})
}

type metadataKey struct{}

func metadata(r *http.Request) *Metadata { return r.Context().Value(metadataKey{}).(*Metadata) }

type countReader struct {
	r io.Reader
	n int
}

func (c *countReader) Read(p []byte) (int, error) { n, e := c.r.Read(p); c.n += n; return n, e }

func (s *Server) queryPermit(w http.ResponseWriter, r *http.Request, tenant, stream string) (func(), bool) {
	policy := metadata(r).Tenants[tenant]
	if stream != "" && !policy.Allows(stream) {
		fail(w, 403, "stream forbidden")
		return nil, false
	}
	if s.QueryLimiter == nil {
		return func() {}, true
	}
	rate, burst := s.QueryLimiter.Rate, s.QueryLimiter.Burst
	if policy.QueryRate > 0 {
		rate = policy.QueryRate
	}
	if policy.QueryBurst > 0 {
		burst = policy.QueryBurst
	}
	release, ok := s.QueryLimiter.AcquirePolicy(tenant, 1, rate, burst)
	if !ok {
		w.Header().Set("Retry-After", "1")
		fail(w, 429, "query quota exceeded")
		return nil, false
	}
	return release, true
}

func tooLarge(err error) bool { var limit *http.MaxBytesError; return errors.As(err, &limit) }

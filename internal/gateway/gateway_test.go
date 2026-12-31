package gateway

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

type testDB struct {
	mu  sync.Mutex
	n   int
	err error
}

func (d *testDB) Insert(_ context.Context, r []Record) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.n += len(r)
	return d.err
}
func TestBatchAcknowledgesAndDrains(t *testing.T) {
	d := &testDB{}
	b := NewBatcher(d, 2, 1000, 100000, 500, 20, time.Millisecond)
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if e := b.Submit(context.Background(), []Record{{Tenant: "a"}}, 10); e != nil {
				t.Error(e)
			}
		}()
	}
	wg.Wait()
	b.Close()
	if d.n != 100 {
		t.Fatal(d.n)
	}
	if !errors.Is(b.Submit(context.Background(), []Record{{Tenant: "a"}}, 1), ErrCapacity) {
		t.Fatal("closed batch accepted")
	}
}
func TestInsertFailure(t *testing.T) {
	d := &testDB{err: errors.New("failed")}
	b := NewBatcher(d, 1, 10, 100, 10, 1, time.Millisecond)
	defer b.Close()
	if b.Submit(context.Background(), []Record{{Tenant: "a"}}, 1) == nil {
		t.Fatal("missing error")
	}
}
func TestTenantScopes(t *testing.T) {
	m, _ := Load("")
	m = &Metadata{Tenants: map[string]Tenant{"a": {ID: "a"}, "b": {ID: "b"}}}
	secret, e := m.Issue("a", "read")
	if e != nil {
		t.Fatal(e)
	}
	tenant, ok := m.Authenticate(secret, "read")
	if !ok || tenant != "a" {
		t.Fatal(tenant, ok)
	}
	if _, ok = m.Authenticate(secret, "ingest"); ok {
		t.Fatal("scope bypass")
	}
	m.Tokens[0].Revoked = true
	if _, ok = m.Authenticate(secret, "read"); ok {
		t.Fatal("revocation bypass")
	}
}
func TestSchemaCompatibility(t *testing.T) {
	a := Schema{Fields: map[string]Field{"name": {Type: "string", Required: true}}}
	b := Schema{Fields: map[string]Field{"name": {Type: "string", Required: true}, "age": {Type: "number"}}}
	if !Compatible(a, b) {
		t.Fatal("optional addition rejected")
	}
	b.Fields["age"] = Field{Type: "number", Required: true}
	if Compatible(a, b) {
		t.Fatal("required addition accepted")
	}
}
func TestValidation(t *testing.T) {
	e := Event{ID: "id", Stream: "stream", Type: "click", Version: 1, Time: time.Now(), Properties: json.RawMessage(`{"x":1}`)}
	if err := e.Validate(time.Now(), time.Hour, time.Minute); err != nil {
		t.Fatal(err)
	}
	if validateFields(map[string]Field{"x": {Type: "string"}}, map[string]any{"x": float64(1)}) == nil {
		t.Fatal("type accepted")
	}
}

func TestLimiter(t *testing.T) {
	l := NewLimiter(1, 2, 1)
	release, ok := l.Acquire("a", 2)
	if !ok {
		t.Fatal("initial admission")
	}
	if _, ok = l.Acquire("a", 1); ok {
		t.Fatal("concurrency limit")
	}
	other, ok := l.Acquire("b", 1)
	if !ok {
		t.Fatal("tenant isolation")
	}
	other()
	release()
	if _, ok = l.Acquire("a", 2); ok {
		t.Fatal("rate limit")
	}
}
func FuzzEventValidation(f *testing.F) {
	f.Add(`{"event_id":"a","stream":"s","event_type":"t","schema_version":1,"properties":{}}`)
	f.Fuzz(func(t *testing.T, input string) {
		var e Event
		if json.Unmarshal([]byte(input), &e) == nil {
			_ = e.Validate(time.Now(), time.Hour, time.Minute)
		}
	})
}

func TestRoundRobinTake(t *testing.T) {
	b := NewBatcher(&testDB{}, 0, 100, 1000, 100, 10, time.Millisecond)
	b.order = []string{"a", "b"}
	b.queues["a"] = []job{{tenant: "a"}, {tenant: "a"}, {tenant: "a"}}
	b.queues["b"] = []job{{tenant: "b"}, {tenant: "b"}}
	for _, want := range []string{"a", "b", "a", "b", "a"} {
		j, ok := b.take(nil)
		if !ok || j.tenant != want {
			t.Fatalf("got %s want %s", j.tenant, want)
		}
	}
	b.Close()
}
func TestSchemaBoundsAndApproval(t *testing.T) {
	low, high := 1.0, 10.0
	f := Field{Type: "number", Minimum: &low, Maximum: &high}
	if validateValue(f, 11.0) == nil || validateValue(f, 4.0) != nil {
		t.Fatal("numeric bounds")
	}
	old := Schema{Stream: "s", Fields: map[string]Field{"color": {Type: "string", Enum: []string{"red"}}}}
	next := Schema{Stream: "s", Fields: map[string]Field{"color": {Type: "string", Enum: []string{"red", "blue"}}}}
	if Compatible(old, next) || !CompatibleApproved(old, next) {
		t.Fatal("enum approval")
	}
}
func TestTenantPolicy(t *testing.T) {
	tenant := Tenant{Streams: []string{"allowed"}}
	if !tenant.Allows("allowed") || tenant.Allows("other") {
		t.Fatal("stream policy")
	}
	l := NewLimiter(1, 2, 1)
	release, ok := l.Begin("a")
	if !ok {
		t.Fatal("begin")
	}
	defer release()
	if _, ok = l.Begin("a"); ok {
		t.Fatal("concurrent decode allowed")
	}
	if !l.Charge("a", 2, 1, 2) || l.Charge("a", 1, 1, 2) {
		t.Fatal("charge")
	}
}

func TestCompressedNDJSONAndPolicy(t *testing.T) {
	m := &Metadata{Tenants: map[string]Tenant{"a": {ID: "a", Streams: []string{"allowed"}}}, Schemas: map[string][]Schema{"a/allowed": {{Stream: "allowed", Version: 1, Fields: map[string]Field{"value": {Type: "number", Required: true}}}}}}
	token, err := m.Issue("a", "ingest")
	if err != nil {
		t.Fatal(err)
	}
	db := &testDB{}
	batch := NewBatcher(db, 1, 100, 1<<20, 100, 1, time.Millisecond)
	defer batch.Close()
	h := (&Server{Batch: batch, Meta: m, Limiter: NewLimiter(100, 100, 4)}).Handler()
	send := func(stream string) int {
		var body bytes.Buffer
		gz := gzip.NewWriter(&body)
		for i := 0; i < 2; i++ {
			fmt.Fprintf(gz, `{"event_id":"id%d","stream":%q,"event_type":"click","schema_version":1,"timestamp":%q,"properties":{"value":1}}
`, i, stream, time.Now().UTC().Format(time.RFC3339Nano))
		}
		gz.Close()
		req := httptest.NewRequest("POST", "/v1/events/batch", &body)
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Encoding", "gzip")
		req.Header.Set("Content-Type", "application/x-ndjson")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w.Code
	}
	if c := send("allowed"); c != http.StatusOK {
		t.Fatal(c)
	}
	if c := send("forbidden"); c != http.StatusForbidden {
		t.Fatal(c)
	}
	if db.n != 2 {
		t.Fatal(db.n)
	}
}

type blockingDB struct{ started chan struct{} }

func (d *blockingDB) Insert(ctx context.Context, _ []Record) error {
	select {
	case d.started <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return ctx.Err()
}
func TestShutdownDeadlineAndCapacity(t *testing.T) {
	db := &blockingDB{started: make(chan struct{}, 1)}
	b := NewBatcher(db, 1, 1, 100, 1, 1, time.Millisecond)
	result := make(chan error, 1)
	go func() { result <- b.Submit(context.Background(), []Record{{Tenant: "a"}}, 1) }()
	select {
	case <-db.started:
	case <-time.After(time.Second):
		t.Fatal("insert did not start")
	}
	if err := b.Submit(context.Background(), []Record{{Tenant: "b"}}, 1); !errors.Is(err, ErrCapacity) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	if err := b.CloseContext(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("expected canceled insert")
		}
	case <-time.After(time.Second):
		t.Fatal("unresolved request")
	}
	b.Close()
}
func TestCircuitRecovery(t *testing.T) {
	b := NewBatcher(&testDB{}, 1, 10, 100, 10, 1, time.Millisecond)
	defer b.Close()
	for i := 0; i < 5; i++ {
		b.recordInsert(errors.New("offline"), time.Millisecond)
	}
	if b.allowInsert() {
		t.Fatal("circuit did not open")
	}
	b.mu.Lock()
	b.openUntil = time.Now().Add(-time.Second)
	b.mu.Unlock()
	if !b.allowInsert() || b.allowInsert() {
		t.Fatal("expected single probe")
	}
	b.recordInsert(nil, time.Millisecond)
	if !b.allowInsert() {
		t.Fatal("circuit did not recover")
	}
}

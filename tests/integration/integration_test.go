package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ranajahanzaib/clickhouse-event-gateway/internal/gateway"
)

func TestNativeInsertAndView(t *testing.T) {
	if os.Getenv("GATEWAY_INTEGRATION") != "1" {
		t.Skip("requires ClickHouse")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	addr := os.Getenv("CLICKHOUSE_ADDR")
	if addr == "" {
		addr = "127.0.0.1:9000"
	}
	user := os.Getenv("CLICKHOUSE_USER")
	password := os.Getenv("CLICKHOUSE_PASSWORD")
	if user == "" {
		user = "gateway"

	}
	db, e := gateway.Open(ctx, addr, "default", user, password)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Conn.Close()
	if e = db.Migrate(ctx); e != nil {
		t.Fatal(e)
	}
	tenant := fmt.Sprintf("test_%d", time.Now().UnixNano())
	ev := gateway.Record{Tenant: tenant, Event: gateway.Event{ID: "one", Stream: "test", Type: "click", Version: 1, Time: time.Now(), Properties: json.RawMessage(`{"x":1}`)}}
	if e = db.Insert(ctx, []gateway.Record{ev}); e != nil {
		t.Fatal(e)
	}
	var n uint64
	if e = db.Conn.QueryRow(ctx, "SELECT sum(n) FROM counts_hourly WHERE tenant=?", tenant).Scan(&n); e != nil || n != 1 {
		t.Fatalf("count %d: %v", n, e)
	}
}

func TestHTTPIsolation(t *testing.T) {
	if os.Getenv("GATEWAY_INTEGRATION") != "1" {
		t.Skip("requires ClickHouse")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	addr := os.Getenv("CLICKHOUSE_ADDR")
	if addr == "" {
		addr = "127.0.0.1:9000"
	}
	user := os.Getenv("CLICKHOUSE_USER")
	password := os.Getenv("CLICKHOUSE_PASSWORD")
	if user == "" {
		user = "gateway"

	}
	db, e := gateway.Open(ctx, addr, "default", user, password)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Conn.Close()
	if e = db.Migrate(ctx); e != nil {
		t.Fatal(e)
	}
	suffix := fmt.Sprint(time.Now().UnixNano())
	a, b := "a"+suffix, "b"+suffix
	m := &gateway.Metadata{Tenants: map[string]gateway.Tenant{a: {ID: a, Streams: []string{"stream"}}, b: {ID: b}}, Schemas: map[string][]gateway.Schema{}}
	for _, tenant := range []string{a, b} {
		m.Schemas[tenant+"/stream"] = []gateway.Schema{{Stream: "stream", Version: 1, Fields: map[string]gateway.Field{"amount": {Type: "number", Required: true}, "category": {Type: "string"}}}}
	}
	ai, _ := m.Issue(a, "ingest")
	ar, _ := m.Issue(a, "read")
	br, _ := m.Issue(b, "read")
	batch := gateway.NewBatcher(db, 1, 1000, 1<<20, 500, 1, time.Millisecond)
	defer batch.Close()
	srv := httptest.NewServer((&gateway.Server{DB: db, Batch: batch, Meta: m}).Handler())
	defer srv.Close()
	request := func(method, path, token, body string) (int, []byte) {
		req, _ := http.NewRequest(method, srv.URL+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		res, e := http.DefaultClient.Do(req)
		if e != nil {
			t.Fatal(e)
		}
		defer res.Body.Close()
		data, _ := io.ReadAll(res.Body)
		return res.StatusCode, data
	}
	now := time.Now().UTC()
	body := fmt.Sprintf(`{"event_id":"one","stream":"stream","event_type":"click","schema_version":1,"timestamp":%q,"properties":{"amount":12,"category":"shop"}}`, now.Format(time.RFC3339Nano))
	if code, data := request("POST", "/v1/events", ai, body); code != 200 {
		t.Fatal(code, string(data))
	}
	path := "/v1/events?stream=stream&from=" + now.Add(-time.Hour).Format(time.RFC3339) + "&to=" + now.Add(time.Hour).Format(time.RFC3339)
	if code, data := request("GET", path, ar, ""); code != 200 || !bytes.Contains(data, []byte("one")) {
		t.Fatal(code, string(data))
	}
	if code, data := request("GET", path, br, ""); code != 200 || string(data) != "[]\n" {
		t.Fatal(code, string(data))
	}
	q := fmt.Sprintf(`{"stream":"stream","from":%q,"to":%q,"interval":"1h","metrics":[{"function":"count"},{"function":"sum","field":"amount"},{"function":"avg","field":"amount"}]}`, now.Add(-time.Hour).Format(time.RFC3339), now.Add(time.Hour).Format(time.RFC3339))
	if code, data := request("POST", "/v1/aggregate", ar, q); code != 200 || !bytes.Contains(data, []byte(`"sum_amount":12`)) {
		t.Fatal(code, string(data))
	}
	if code, data := request("POST", "/v1/aggregate", br, q); code != 200 || string(data) != "[]\n" {
		t.Fatal(code, string(data))
	}
	grouped := strings.Replace(q, `"interval":"1h"`, `"interval":"1h","group_by":["category","event_type"]`, 1)
	if code, data := request("POST", "/v1/aggregate", ar, grouped); code != 200 || !bytes.Contains(data, []byte(`"category":"shop"`)) {
		t.Fatal(code, string(data))
	}
	if code, data := request("GET", "/v1/usage", ar, ""); code != 200 || !bytes.Contains(data, []byte(`"stored_events":1`)) {
		t.Fatal(code, string(data))
	}
	forbidden := strings.Replace(q, `"stream":"stream"`, `"stream":"other"`, 1)
	if code, _ := request("POST", "/v1/aggregate", ar, forbidden); code != 403 {
		t.Fatal(code)
	}
	if code, _ := request("POST", "/v1/events", ar, body); code != 403 {
		t.Fatal(code)
	}
}

func TestInsertDeduplication(t *testing.T) {
	if os.Getenv("GATEWAY_INTEGRATION") != "1" {
		t.Skip("requires ClickHouse")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	addr := os.Getenv("CLICKHOUSE_ADDR")
	if addr == "" {
		addr = "127.0.0.1:9000"
	}
	user := os.Getenv("CLICKHOUSE_USER")
	password := os.Getenv("CLICKHOUSE_PASSWORD")
	if user == "" {
		user = "gateway"

	}
	db, e := gateway.Open(ctx, addr, "default", user, password)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Conn.Close()
	if e = db.Migrate(ctx); e != nil {
		t.Fatal(e)
	}
	tenant := fmt.Sprintf("dedup_%d", time.Now().UnixNano())
	b := gateway.NewBatcher(db, 1, 100, 1<<20, 100, 10, time.Millisecond)
	defer b.Close()
	rows := []gateway.Record{{Tenant: tenant, Event: gateway.Event{ID: "one", Stream: "test", Type: "click", Version: 1, Time: time.Now(), Properties: json.RawMessage(`{"x":1}`)}}}
	for i := 0; i < 2; i++ {
		if e = b.SubmitKey(ctx, rows, 100, "key"); e != nil {
			t.Fatal(e)
		}
	}
	var raw, view uint64
	if e = db.Conn.QueryRow(ctx, "SELECT count() FROM events WHERE tenant=?", tenant).Scan(&raw); e != nil {
		t.Fatal(e)
	}
	if e = db.Conn.QueryRow(ctx, "SELECT sum(n) FROM counts_hourly WHERE tenant=?", tenant).Scan(&view); e != nil {
		t.Fatal(e)
	}
	if raw != 1 || view != 1 {
		t.Fatalf("raw=%d view=%d", raw, view)
	}
}

func TestManagedView(t *testing.T) {
	if os.Getenv("GATEWAY_INTEGRATION") != "1" {
		t.Skip("requires ClickHouse")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	addr := os.Getenv("CLICKHOUSE_ADDR")
	if addr == "" {
		addr = "127.0.0.1:9000"
	}
	user := os.Getenv("CLICKHOUSE_USER")
	password := os.Getenv("CLICKHOUSE_PASSWORD")
	if user == "" {
		user = "gateway"

	}
	db, e := gateway.Open(ctx, addr, "default", user, password)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Conn.Close()
	if e = db.Migrate(ctx); e != nil {
		t.Fatal(e)
	}
	id := fmt.Sprintf("v%d", time.Now().UnixNano())
	view := gateway.View{Name: id, Tenant: id, Stream: "test", Version: 1, Interval: "1h", Dimensions: []string{"event_type"}, Metrics: []gateway.Metric{{Function: "count"}, {Function: "sum", Field: "amount"}, {Function: "avg", Field: "amount"}}}
	if e = view.Create(ctx, db); e != nil {
		t.Fatal(e)
	}
	defer db.Conn.Exec(context.Background(), "DROP VIEW IF EXISTS gateway_mv_"+id+"_v1")
	defer db.Conn.Exec(context.Background(), "DROP TABLE IF EXISTS gateway_mv_"+id+"_v1_data")
	row := gateway.Record{Tenant: id, Event: gateway.Event{ID: "one", Stream: "test", Type: "click", Version: 1, Time: time.Now(), Properties: json.RawMessage(`{"amount":12}`)}}
	if e = db.Insert(ctx, []gateway.Record{row}); e != nil {
		t.Fatal(e)
	}
	var n uint64
	var sum float64
	if e = db.Conn.QueryRow(ctx, "SELECT countMerge(m_0), sumMerge(m_1) FROM gateway_mv_"+id+"_v1_data").Scan(&n, &sum); e != nil || n != 1 || sum != 12 {
		t.Fatalf("%d %f %v", n, sum, e)
	}
	if e = view.Backfill(ctx, db, row.Time.Add(time.Hour), row.Time.Add(2*time.Hour)); e != nil {
		t.Fatal(e)
	}
}

func TestConnectionLossAndRecovery(t *testing.T) {
	if os.Getenv("GATEWAY_INTEGRATION") != "1" {
		t.Skip("requires ClickHouse")
	}
	addr := os.Getenv("CLICKHOUSE_ADDR")
	if addr == "" {
		addr = "127.0.0.1:9000"
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	connections := map[net.Conn]bool{}
	var offline atomic.Bool
	defer func() {
		listener.Close()
		mu.Lock()
		for c := range connections {
			c.Close()
		}
		mu.Unlock()
	}()
	go func() {
		for {
			client, e := listener.Accept()
			if e != nil {
				return
			}
			if offline.Load() {
				client.Close()
				continue
			}
			upstream, e := net.DialTimeout("tcp", addr, 2*time.Second)
			if e != nil {
				client.Close()
				continue
			}
			mu.Lock()
			if offline.Load() {
				mu.Unlock()
				client.Close()
				upstream.Close()
				continue
			}
			connections[client] = true
			connections[upstream] = true
			mu.Unlock()
			go func() {
				defer func() {
					client.Close()
					upstream.Close()
					mu.Lock()
					delete(connections, client)
					delete(connections, upstream)
					mu.Unlock()
				}()
				go func() { _, _ = io.Copy(upstream, client); upstream.Close() }()
				_, _ = io.Copy(client, upstream)
			}()
		}
	}()
	user := os.Getenv("CLICKHOUSE_USER")
	password := os.Getenv("CLICKHOUSE_PASSWORD")
	if user == "" {
		user = "gateway"

	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	db, err := gateway.Open(ctx, listener.Addr().String(), "default", user, password)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Conn.Close()
	if err = db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	offline.Store(true)
	mu.Lock()
	for c := range connections {
		c.Close()
	}
	mu.Unlock()
	short, c := context.WithTimeout(ctx, 2*time.Second)
	err = db.Conn.Ping(short)
	c()
	if err == nil {
		t.Fatal("expected connection failure")
	}
	offline.Store(false)
	for {
		short, c = context.WithTimeout(ctx, 2*time.Second)
		err = db.Conn.Ping(short)
		c()
		if err == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("database did not recover", err)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"time"
)

type BenchmarkResult struct {
	Events          int64   `json:"events"`
	Rejected        int64   `json:"rejected"`
	Seconds         float64 `json:"seconds"`
	EventsPerSecond float64 `json:"events_per_second"`
	P50MS           float64 `json:"p50_ms"`
	P95MS           float64 `json:"p95_ms"`
	P99MS           float64 `json:"p99_ms"`
	Seed            int64   `json:"seed"`
}

func Benchmark(ctx context.Context, url, token string, n int64, batch int, seed int64) (BenchmarkResult, error) {
	result := BenchmarkResult{Seed: seed}
	if n < 1 || batch < 1 || batch > 10000 || token == "" {
		return result, fmt.Errorf("invalid benchmark parameters")
	}
	client := &http.Client{Timeout: 60 * time.Second}
	defer client.CloseIdleConnections()
	start := time.Now()
	var latency []float64
	for i := int64(0); i < n; {
		count := min(int64(batch), n-i)
		events := make([]map[string]any, 0, count)
		for j := int64(0); j < count; j++ {
			index := i + j
			events = append(events, map[string]any{"event_id": fmt.Sprintf("bench_%d_%d", seed, index), "stream": "benchmark", "event_type": "click", "schema_version": 1, "timestamp": start.UTC().Format(time.RFC3339Nano), "properties": map[string]any{"value": (index + seed) % 100}})
		}
		data, err := json.Marshal(events)
		if err != nil {
			return result, err
		}
		req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(data))
		if err != nil {
			return result, err
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		t := time.Now()
		res, err := client.Do(req)
		if err != nil {
			result.Rejected += count
		} else {
			_, _ = io.Copy(io.Discard, res.Body)
			res.Body.Close()
			if res.StatusCode == 200 {
				result.Events += count
			} else {
				result.Rejected += count
			}
		}
		latency = append(latency, float64(time.Since(t).Microseconds())/1000)
		i += count
		if ctx.Err() != nil {
			return result, ctx.Err()
		}
	}
	result.Seconds = time.Since(start).Seconds()
	result.EventsPerSecond = float64(result.Events) / result.Seconds
	sort.Float64s(latency)
	pct := func(p float64) float64 { return latency[int(float64(len(latency)-1)*p)] }
	result.P50MS = pct(.5)
	result.P95MS = pct(.95)
	result.P99MS = pct(.99)
	return result, nil
}

// NativeBenchmark measures the database insert path without HTTP or gateway batching.
func NativeBenchmark(ctx context.Context, db *Database, tenant string, n int64, batch int, seed int64) (BenchmarkResult, error) {
	result := BenchmarkResult{Seed: seed}
	if !ValidTenantID(tenant) || n < 1 || batch < 1 || batch > 10000 {
		return result, fmt.Errorf("invalid native benchmark parameters")
	}
	start := time.Now().UTC()
	prefix := fmt.Sprintf("native_%d_%d", seed, start.UnixNano())
	var latency []float64
	for i := int64(0); i < n; {
		count := min(int64(batch), n-i)
		rows := make([]Record, 0, count)
		for j := int64(0); j < count; j++ {
			rows = append(rows, Record{Tenant: tenant, Event: Event{ID: fmt.Sprintf("%s_%d", prefix, i+j), Stream: "benchmark", Type: "click", Version: 1, Time: start, Properties: json.RawMessage(fmt.Sprintf(`{"value":%d}`, (i+j+seed)%100))}})
		}
		t := time.Now()
		err := db.Insert(ctx, rows)
		latency = append(latency, float64(time.Since(t).Microseconds())/1000)
		if err != nil {
			result.Rejected += count
			return result, err
		}
		result.Events += count
		i += count
	}
	result.Seconds = time.Since(start).Seconds()
	result.EventsPerSecond = float64(result.Events) / result.Seconds
	sort.Float64s(latency)
	pct := func(p float64) float64 { return latency[int(float64(len(latency)-1)*p)] }
	result.P50MS = pct(.5)
	result.P95MS = pct(.95)
	result.P99MS = pct(.99)
	return result, nil
}

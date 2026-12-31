// Command generator sends deterministic batches to a running gateway.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"html/template"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"time"

	"github.com/ranajahanzaib/clickhouse-event-gateway/internal/gateway"
)

type result struct {
	Events                       int64
	Requests                     int
	Rejected                     int
	Seconds, Rate, P50, P95, P99 float64
	OS, Arch, Go, Commit         string
	Seed                         int
}

func main() {
	n := flag.Int64("events", 1000000, "event count")
	batch := flag.Int("batch", 500, "events per request")
	url := flag.String("url", "http://127.0.0.1:8080/v1/events/batch", "endpoint")
	seed := flag.Int("seed", 42, "distribution seed")
	out := flag.String("out", "benchmarks/reports/run", "output prefix")
	commit := flag.String("commit", "unknown", "gateway commit")
	nativeRow := flag.String("native-row", "", "native row baseline JSON")
	nativeBatch := flag.String("native-batch", "", "native batch baseline JSON")
	reportOnly := flag.String("report-only", "", "existing JSON result to render")
	flag.Parse()
	if *reportOnly != "" {
		data, err := os.ReadFile(*reportOnly)
		if err != nil {
			panic(err)
		}
		var r result
		if err = json.Unmarshal(data, &r); err != nil {
			panic(err)
		}
		if err = render(r, *reportOnly, *nativeRow, *nativeBatch); err != nil {
			panic(err)
		}
		return
	}
	if *n < 1 || *batch < 1 || *batch > 10000 || os.Getenv("GATEWAY_TOKEN") == "" {
		fmt.Fprintln(os.Stderr, "invalid workload or missing GATEWAY_TOKEN")
		os.Exit(1)
	}
	client := &http.Client{Timeout: 60 * time.Second}
	r := result{OS: runtime.GOOS, Arch: runtime.GOARCH, Go: runtime.Version(), Commit: *commit, Seed: *seed}
	var lat []float64
	start := time.Now()
	for i := int64(0); i < *n; {
		rows := make([]map[string]any, 0, *batch)
		for len(rows) < *batch && i < *n {
			rows = append(rows, map[string]any{"event_id": fmt.Sprintf("bench_%d_%d", *seed, i), "stream": "benchmark", "event_type": "click", "schema_version": 1, "timestamp": time.Now().UTC().Format(time.RFC3339Nano), "properties": map[string]any{"value": (i + int64(*seed)) % 100}})
			i++
		}
		b, _ := json.Marshal(rows)
		req, _ := http.NewRequest("POST", *url, bytes.NewReader(b))
		req.Header.Set("Authorization", "Bearer "+os.Getenv("GATEWAY_TOKEN"))
		req.Header.Set("Content-Type", "application/json")
		t := time.Now()
		resp, e := client.Do(req)
		lat = append(lat, float64(time.Since(t).Microseconds())/1000)
		r.Requests++
		if e != nil {
			r.Rejected += len(rows)
			continue
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 200 {
			r.Rejected += len(rows)
		} else {
			r.Events += int64(len(rows))
		}
	}
	r.Seconds = time.Since(start).Seconds()
	r.Rate = float64(r.Events) / r.Seconds
	sort.Float64s(lat)
	pct := func(p float64) float64 { return lat[int(float64(len(lat)-1)*p)] }
	r.P50 = pct(.5)
	r.P95 = pct(.95)
	r.P99 = pct(.99)
	b, _ := json.MarshalIndent(r, "", "  ")
	if e := os.WriteFile(*out+".json", b, 0644); e != nil {
		panic(e)
	}
	if e := render(r, *out+".json", "", ""); e != nil {
		panic(e)
	}
}

func render(r result, path, rowPath, batchPath string) error {
	f, e := os.Create(path[:len(path)-len(filepath.Ext(path))] + ".html")
	if e != nil {
		return e
	}
	defer f.Close()
	funcs := template.FuncMap{"width": func(v, max float64) float64 {
		if max <= 0 {
			return 0
		}
		return 280 * v / max
	}}
	t, e := template.New("report").Funcs(funcs).Parse(report)
	if e != nil {
		return e
	}
	var row, batch *gateway.BenchmarkResult
	for _, item := range []struct {
		path string
		dst  **gateway.BenchmarkResult
	}{{rowPath, &row}, {batchPath, &batch}} {
		if item.path == "" {
			continue
		}
		data, err := os.ReadFile(item.path)
		if err != nil {
			return err
		}
		var v gateway.BenchmarkResult
		if err = json.Unmarshal(data, &v); err != nil {
			return err
		}
		*item.dst = &v
	}
	return t.Execute(f, struct {
		result
		Raw                    string
		NativeRow, NativeBatch *gateway.BenchmarkResult
		RowFile, BatchFile     string
	}{r, filepath.Base(path), row, batch, filepath.Base(rowPath), filepath.Base(batchPath)})
}

const report = `<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width"><title>Gateway benchmark</title>
<style>body{background:#161b22;color:#e6edf3;font:16px/1.6 system-ui;max-width:900px;margin:4rem auto;padding:0 1rem}h1,h2{color:#8cdbed}table{border-collapse:collapse;width:100%}td,th{padding:.6rem;text-align:left;border-bottom:1px solid #47515d}.bar{background:#4bb9c8;height:12px;min-width:1px}a{color:#8cdbed}svg{margin:1rem 0}@media(prefers-reduced-motion:reduce){*{animation:none!important}}</style>
<h1>Gateway benchmark</h1><p>{{.OS}} / {{.Arch}} · {{.Go}} · commit {{.Commit}} · seed {{.Seed}}</p>
<h2>Ingestion</h2><table><tr><th>Metric</th><th>Value</th></tr><tr><td>Inserted events</td><td>{{.Events}}</td></tr><tr><td>Events/s</td><td>{{printf "%.2f" .Rate}}</td></tr><tr><td>Seconds</td><td>{{printf "%.2f" .Seconds}}</td></tr><tr><td>Rejected events</td><td>{{.Rejected}}</td></tr></table>
<h2>Request latency</h2>
<svg role="img" aria-label="Request latency percentiles in milliseconds, with values in the following table" viewBox="0 0 320 90" style="width:100%;max-width:640px">
<g fill="#e6edf3" font-size="12"><text x="0" y="17">p50</text><text x="0" y="47">p95</text><text x="0" y="77">p99</text></g>
<g fill="#4bb9c8"><rect x="35" y="5" height="16" width="{{printf "%.1f" (width .P50 .P99)}}"/><rect x="35" y="35" height="16" width="{{printf "%.1f" (width .P95 .P99)}}"/><rect x="35" y="65" height="16" width="{{printf "%.1f" (width .P99 .P99)}}"/></g></svg>
<table><tr><th>Percentile</th><th>Milliseconds</th></tr><tr><td>p50</td><td>{{printf "%.2f" .P50}}</td></tr><tr><td>p95</td><td>{{printf "%.2f" .P95}}</td></tr><tr><td>p99</td><td>{{printf "%.2f" .P99}}</td></tr></table>
{{if and .NativeRow .NativeBatch}}
<h2>Native insert baseline</h2><p>Separate 200-event direct database runs, without HTTP or gateway batching.</p>
<table><tr><th>Mode</th><th>Events</th><th>Events/s</th><th>Seconds</th></tr>
<tr><td>Row by row</td><td>{{.NativeRow.Events}}</td><td>{{printf "%.2f" .NativeRow.EventsPerSecond}}</td><td>{{printf "%.3f" .NativeRow.Seconds}}</td></tr>
<tr><td>Batch</td><td>{{.NativeBatch.Events}}</td><td>{{printf "%.2f" .NativeBatch.EventsPerSecond}}</td><td>{{printf "%.3f" .NativeBatch.Seconds}}</td></tr></table>
<p><a href="{{.RowFile}}">Row results</a> · <a href="{{.BatchFile}}">Batch results</a></p>
{{end}}
<h2>Method</h2><p>Sequential HTTP batches measured end to end. Failed requests count as rejected. No warm-up is excluded. Results depend on the deployment.</p><p><a href="{{.Raw}}">Raw results</a></p></html>`

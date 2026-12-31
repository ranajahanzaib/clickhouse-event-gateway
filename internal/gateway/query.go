package gateway

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
)

type Query struct {
	Stream   string    `json:"stream"`
	From     time.Time `json:"from"`
	To       time.Time `json:"to"`
	Interval string    `json:"interval"`
	GroupBy  []string  `json:"group_by"`
	Metrics  []Metric  `json:"metrics"`
}
type Metric struct {
	Function string `json:"function"`
	Field    string `json:"field,omitempty"`
}
type EventRow struct {
	ID      string    `json:"event_id"`
	Stream  string    `json:"stream"`
	Type    string    `json:"event_type"`
	Version uint32    `json:"schema_version"`
	Time    time.Time `json:"timestamp"`
	Payload string    `json:"payload"`
}

func (s *Server) query(w http.ResponseWriter, r *http.Request) {
	t, ok := s.auth(w, r, "read")
	if !ok {
		return
	}
	q := r.URL.Query()
	from, e := time.Parse(time.RFC3339Nano, q.Get("from"))
	if e != nil {
		fail(w, 400, "from required")
		return
	}
	to, e := time.Parse(time.RFC3339Nano, q.Get("to"))
	if e != nil || !to.After(from) || to.Sub(from) > 31*24*time.Hour {
		fail(w, 400, "invalid time range")
		return
	}
	stream := q.Get("stream")
	if !namePattern.MatchString(stream) {
		fail(w, 400, "invalid stream")
		return
	}
	release, allowed := s.queryPermit(w, r, t, stream)
	if !allowed {
		return
	}
	defer release()
	limit := 100
	if n, e := strconv.Atoi(q.Get("limit")); e == nil && n > 0 && n <= 1000 {
		limit = n
	}
	ctx, c := context.WithTimeout(r.Context(), 10*time.Second)
	defer c()
	ctx = ch.Context(ctx, ch.WithSettings(ch.Settings{"max_memory_usage": uint64(256 << 20), "max_execution_time": 10, "max_result_rows": 10000, "result_overflow_mode": "throw"}))
	sql := "SELECT event_id, stream, event_type, schema_version, timestamp, payload FROM events WHERE tenant=? AND stream=? AND timestamp>=? AND timestamp<?"
	params := []any{t, stream, from, to}
	if typ := q.Get("event_type"); typ != "" {
		if !namePattern.MatchString(typ) {
			fail(w, 400, "invalid event type")
			return
		}
		sql += " AND event_type=?"
		params = append(params, typ)
	}
	if version := q.Get("schema_version"); version != "" {
		n, err := strconv.ParseUint(version, 10, 32)
		if err != nil || n == 0 {
			fail(w, 400, "invalid schema version")
			return
		}
		sql += " AND schema_version=?"
		params = append(params, n)
	}
	if field := q.Get("property"); field != "" {
		if !namePattern.MatchString(field) {
			fail(w, 400, "invalid property")
			return
		}
		allowed := false
		for _, schema := range metadata(r).Schemas[t+"/"+stream] {
			if f, ok := schema.Fields[field]; ok && f.Type == "string" {
				allowed = true
			}
		}
		if !allowed {
			fail(w, 400, "unsupported property")
			return
		}
		sql += " AND JSONExtractString(payload, ?)=?"
		params = append(params, field, q.Get("value"))
	}
	if cursor := q.Get("cursor"); cursor != "" {
		raw, err := base64.RawURLEncoding.DecodeString(cursor)
		var v struct {
			Time time.Time
			ID   string
		}
		if err != nil || json.Unmarshal(raw, &v) != nil || v.Time.IsZero() || len(v.ID) > 128 {
			fail(w, 400, "invalid cursor")
			return
		}
		sql += " AND (timestamp,event_id) > (?,?)"
		params = append(params, v.Time, v.ID)
	}
	sql += " ORDER BY timestamp,event_id LIMIT ?"
	params = append(params, limit)
	rows, e := s.DB.Conn.Query(ctx, sql, params...)
	if e != nil {
		fail(w, 503, "query failed")
		return
	}
	defer rows.Close()
	out := []EventRow{}
	for rows.Next() {
		var v EventRow
		if e = rows.Scan(&v.ID, &v.Stream, &v.Type, &v.Version, &v.Time, &v.Payload); e != nil {
			fail(w, 503, "query failed")
			return
		}
		out = append(out, v)
	}
	if rows.Err() != nil {
		fail(w, 503, "query failed")
		return
	}
	if len(out) == limit {
		last := out[len(out)-1]
		raw, _ := json.Marshal(struct {
			Time time.Time
			ID   string
		}{last.Time, last.ID})
		w.Header().Set("X-Next-Cursor", base64.RawURLEncoding.EncodeToString(raw))
	}
	if q.Get("format") == "ndjson" {
		w.Header().Set("Content-Type", "application/x-ndjson")
		enc := json.NewEncoder(w)
		for _, row := range out {
			if enc.Encode(row) != nil {
				return
			}
		}
		return
	}
	reply(w, 200, out)
}
func (s *Server) aggregate(w http.ResponseWriter, r *http.Request) {
	t, ok := s.auth(w, r, "read")
	if !ok {
		return
	}
	var q Query
	if json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&q) != nil || !namePattern.MatchString(q.Stream) || !q.To.After(q.From) || q.To.Sub(q.From) > 31*24*time.Hour {
		fail(w, 400, "invalid query")
		return
	}
	release, allowed := s.queryPermit(w, r, t, q.Stream)
	if !allowed {
		return
	}
	defer release()
	buckets := map[string]string{"1m": "toStartOfMinute(timestamp)", "1h": "toStartOfHour(timestamp)", "1d": "toStartOfDay(timestamp)"}
	bucket, ok := buckets[q.Interval]
	if !ok {
		fail(w, 400, "invalid interval")
		return
	}
	group := ""
	dimensions := []string{}
	seenDimensions := map[string]bool{}
	if len(q.GroupBy) > 4 {
		fail(w, 400, "too many dimensions")
		return
	}
	for i, d := range q.GroupBy {
		if !namePattern.MatchString(d) || seenDimensions[d] {
			fail(w, 400, "invalid dimension")
			return
		}
		seenDimensions[d] = true
		if d == "event_type" {
			group += ", event_type"
		} else {
			approved := false
			for _, schema := range metadata(r).Schemas[t+"/"+q.Stream] {
				if f, ok := schema.Fields[d]; ok && f.Type == "string" {
					approved = true
				}
			}
			if !approved {
				fail(w, 400, "unsupported dimension")
				return
			}
			group += fmt.Sprintf(", JSONExtractString(payload, '%s') AS dim_%d", d, i)
		}
		dimensions = append(dimensions, d)
	}
	if len(q.Metrics) == 0 || len(q.Metrics) > 8 {
		fail(w, 400, "invalid metrics")
		return
	}
	expressions := []string{}
	labels := []string{}
	seen := map[string]bool{}
	for _, m := range q.Metrics {
		label := m.Function
		if m.Field != "" {
			label += "_" + m.Field
		}
		if seen[label] {
			fail(w, 400, "duplicate metric")
			return
		}
		seen[label] = true
		var expr string
		if m.Function == "count" && m.Field == "" {
			expr = "toFloat64(count())"
		} else {
			if !namePattern.MatchString(m.Field) {
				fail(w, 400, "invalid field")
				return
			}
			approved := false
			for _, schema := range metadata(r).Schemas[t+"/"+q.Stream] {
				if f, ok := schema.Fields[m.Field]; ok && ((m.Function == "sum" || m.Function == "avg") && f.Type == "number" || m.Function == "uniq" && f.Type == "string") {
					approved = true
				}
			}
			if !approved {
				fail(w, 400, "unsupported metric field")
				return
			}
			switch m.Function {
			case "sum", "avg":
				expr = fmt.Sprintf("ifNull(%s(JSONExtract(payload, '%s', 'Nullable(Float64)')), 0)", m.Function, m.Field)
			case "uniq":
				expr = fmt.Sprintf("toFloat64(uniqCombined64(JSONExtractString(payload, '%s')))", m.Field)
			default:
				fail(w, 400, "unsupported metric")
				return
			}
		}
		expressions = append(expressions, fmt.Sprintf("%s AS metric_%d", expr, len(labels)))
		labels = append(labels, label)
	}
	groupKeys := ""
	for i, d := range dimensions {
		if d == "event_type" {
			groupKeys += ", event_type"
		} else {
			groupKeys += fmt.Sprintf(", dim_%d", i)
		}
	}
	sql := fmt.Sprintf("SELECT %s AS bucket%s, %s FROM events WHERE tenant=? AND stream=? AND timestamp>=? AND timestamp<? GROUP BY bucket%s ORDER BY bucket%s LIMIT 10000", bucket, group, strings.Join(expressions, ", "), groupKeys, groupKeys)
	viewCompatible := len(dimensions) == 0 || len(dimensions) == 1 && dimensions[0] == "event_type"
	if viewCompatible && len(q.Metrics) == 1 && q.Metrics[0].Function == "count" && q.Interval == "1h" && q.From.Equal(q.From.Truncate(time.Hour)) && q.To.Equal(q.To.Truncate(time.Hour)) {
		sql = fmt.Sprintf("SELECT hour AS bucket%s, toFloat64(sum(n)) AS metric_0 FROM counts_hourly WHERE tenant=? AND stream=? AND hour>=? AND hour<? GROUP BY bucket%s ORDER BY bucket%s LIMIT 10000", group, groupKeys, groupKeys)
	}
	ctx, c := context.WithTimeout(r.Context(), 10*time.Second)
	defer c()
	ctx = ch.Context(ctx, ch.WithSettings(ch.Settings{"max_memory_usage": uint64(256 << 20), "max_execution_time": 10, "max_result_rows": 10000, "result_overflow_mode": "throw"}))
	rows, e := s.DB.Conn.Query(ctx, sql, t, q.Stream, q.From, q.To)
	if e != nil {
		fail(w, 503, "query failed")
		return
	}
	defer rows.Close()
	out := []map[string]any{}
	for rows.Next() {
		var bucket time.Time
		dims := make([]string, len(dimensions))
		values := make([]float64, len(labels))
		dest := []any{&bucket}
		for i := range dims {
			dest = append(dest, &dims[i])
		}
		for i := range values {
			dest = append(dest, &values[i])
		}
		e = rows.Scan(dest...)
		if e != nil {
			fail(w, 503, "query failed")
			return
		}
		v := map[string]any{"bucket": bucket}
		for i, label := range labels {
			v[label] = values[i]
		}
		for i, d := range dimensions {
			v[d] = dims[i]
		}
		out = append(out, v)
	}
	if rows.Err() != nil {
		fail(w, 503, "query failed")
		return
	}
	reply(w, 200, out)
}

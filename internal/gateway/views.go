package gateway

import (
	"context"
	"fmt"
	"strings"
	"time"
)

type View struct {
	Name       string   `json:"name"`
	Tenant     string   `json:"tenant"`
	Stream     string   `json:"stream"`
	Version    int      `json:"version"`
	Interval   string   `json:"interval"`
	Dimensions []string `json:"dimensions"`
	Metrics    []Metric `json:"metrics"`
}

func (v View) definition() (name, selectSQL, columns, order string, err error) {
	invalid := func() (string, string, string, string, error) {
		return "", "", "", "", fmt.Errorf("invalid view definition")
	}
	if !namePattern.MatchString(v.Name) || !namePattern.MatchString(v.Tenant) || !namePattern.MatchString(v.Stream) || v.Version < 1 || len(v.Dimensions) > 8 || len(v.Metrics) == 0 || len(v.Metrics) > 8 {
		return invalid()
	}
	bucket := map[string]string{"1m": "toStartOfMinute(timestamp)", "1h": "toStartOfHour(timestamp)", "1d": "toStartOfDay(timestamp)"}[v.Interval]
	if bucket == "" {
		return invalid()
	}
	name = fmt.Sprintf("gateway_mv_%s_v%d", v.Name, v.Version)
	sel := []string{"tenant", "stream", bucket + " AS bucket"}
	cols := []string{"tenant String", "stream LowCardinality(String)", "bucket DateTime('UTC')"}
	keys := []string{"tenant", "stream", "bucket"}
	seen := map[string]bool{}
	for _, d := range v.Dimensions {
		if !namePattern.MatchString(d) || seen[d] {
			return invalid()
		}
		seen[d] = true
		col := "d_" + d
		expr := "event_type"
		if d != "event_type" {
			expr = fmt.Sprintf("JSONExtractString(payload, '%s')", d)
		}
		sel = append(sel, expr+" AS "+col)
		cols = append(cols, col+" String")
		keys = append(keys, col)
	}
	for i, m := range v.Metrics {
		var expr, typ string
		switch m.Function {
		case "count":
			if m.Field != "" {
				return invalid()
			}
			expr = "countState()"
			typ = "AggregateFunction(count)"
		case "sum", "avg":
			if !namePattern.MatchString(m.Field) {
				return invalid()
			}
			expr = fmt.Sprintf("%sState(JSONExtractFloat(payload, '%s'))", m.Function, m.Field)
			typ = fmt.Sprintf("AggregateFunction(%s, Float64)", m.Function)
		case "uniq":
			if !namePattern.MatchString(m.Field) {
				return invalid()
			}
			expr = fmt.Sprintf("uniqCombined64State(JSONExtractString(payload, '%s'))", m.Field)
			typ = "AggregateFunction(uniqCombined64, String)"
		default:
			return invalid()
		}
		col := fmt.Sprintf("m_%d", i)
		sel = append(sel, expr+" AS "+col)
		cols = append(cols, col+" "+typ)
	}
	order = strings.Join(keys, ", ")
	selectSQL = fmt.Sprintf("SELECT %s FROM events WHERE tenant='%s' AND stream='%s'", strings.Join(sel, ", "), v.Tenant, v.Stream)
	columns = strings.Join(cols, ", ")
	return
}
func (v View) Create(ctx context.Context, d *Database) error {
	name, query, columns, keys, err := v.definition()
	if err != nil {
		return err
	}
	if err = d.Conn.Exec(ctx, fmt.Sprintf("CREATE TABLE %s_data (%s) ENGINE=AggregatingMergeTree PARTITION BY toYYYYMM(bucket) ORDER BY (%s)", name, columns, keys)); err != nil {
		return err
	}
	return d.Conn.Exec(ctx, fmt.Sprintf("CREATE MATERIALIZED VIEW %s TO %s_data AS %s GROUP BY %s", name, name, query, keys))
}
func (v View) Backfill(ctx context.Context, d *Database, from, to time.Time) error {
	name, query, _, keys, err := v.definition()
	if err != nil {
		return err
	}
	if from.IsZero() || !to.After(from) {
		return fmt.Errorf("valid backfill range required")
	}
	return d.Conn.Exec(ctx, fmt.Sprintf("INSERT INTO %s_data %s AND timestamp>=? AND timestamp<? GROUP BY %s", name, query, keys), from, to)
}

package gateway

import (
	"encoding/json"
	"fmt"
	"os"
	"time"
)

type Config struct {
	Retention Retention   `json:"retention"`
	Listen    string      `json:"listen"`
	Metadata  string      `json:"metadata"`
	Batch     BatchConfig `json:"batch"`
	Limits    LimitConfig `json:"limits"`
}
type BatchConfig struct {
	FlushBytes  int  `json:"flush_bytes"`
	TenantBytes int  `json:"tenant_bytes"`
	Adaptive    bool `json:"adaptive"`
	Workers     int  `json:"workers"`
	QueueRows   int  `json:"queue_rows"`
	QueueBytes  int  `json:"queue_bytes"`
	TenantRows  int  `json:"tenant_rows"`
	FlushRows   int  `json:"flush_rows"`
	IntervalMS  int  `json:"interval_ms"`
}
type LimitConfig struct {
	QueryRate     float64 `json:"query_rate"`
	QueryBurst    float64 `json:"query_burst"`
	LateHours     int     `json:"late_hours"`
	FutureSeconds int     `json:"future_seconds"`
	Rate          float64 `json:"rate"`
	Burst         float64 `json:"burst"`
	Concurrent    int     `json:"concurrent"`
}

func DefaultConfig() Config {
	return Config{Retention: Retention{HotDays: 14, TotalDays: 365}, Listen: "127.0.0.1:8080", Metadata: "gateway-metadata.json", Batch: BatchConfig{FlushBytes: 8 << 20, TenantBytes: 64 << 20, Workers: 4, QueueRows: 100000, QueueBytes: 256 << 20, TenantRows: 10000, FlushRows: 10000, IntervalMS: 500}, Limits: LimitConfig{Rate: 20000, Burst: 100000, Concurrent: 16, QueryRate: 10, QueryBurst: 20, LateHours: 8760, FutureSeconds: 300}}
}
func ReadConfig(path string) (Config, error) {
	c := DefaultConfig()
	if path != "" {
		b, e := os.ReadFile(path)
		if e != nil {
			return c, e
		}
		if e = json.Unmarshal(b, &c); e != nil {
			return c, e
		}
	}
	if err := c.Retention.Validate(); err != nil {
		return c, err
	}
	b := c.Batch
	l := c.Limits
	if c.Listen == "" || c.Metadata == "" || b.FlushBytes < 1 || b.TenantBytes < 1 || b.TenantBytes > b.QueueBytes || b.Workers < 1 || b.Workers > 64 || b.QueueRows < 1 || b.QueueBytes < 1 || b.TenantRows < 1 || b.FlushRows < 1 || b.IntervalMS < 1 || l.Rate <= 0 || l.Burst <= 0 || l.Concurrent < 1 || l.QueryRate <= 0 || l.QueryBurst <= 0 || l.LateHours < 1 || l.LateHours > 876000 || l.FutureSeconds < 1 || l.FutureSeconds > 86400 {
		return c, fmt.Errorf("invalid configuration")
	}
	return c, nil
}
func (c BatchConfig) Interval() time.Duration { return time.Duration(c.IntervalMS) * time.Millisecond }

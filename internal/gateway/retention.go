package gateway

import (
	"context"
	"fmt"
	"sort"
	"strings"
)

type Retention struct {
	HotDays   int  `json:"hot_days"`
	TotalDays int  `json:"total_days"`
	Tiered    bool `json:"tiered"`
}

func (r Retention) Validate() error {
	if r.TotalDays < 1 || r.TotalDays > 36500 || r.HotDays < 1 || r.HotDays > r.TotalDays {
		return fmt.Errorf("invalid retention days")
	}
	return nil
}

// Apply changes the raw event TTL. Tiered mode requires the server's hot_cold policy.
func (d *Database) ApplyRetention(ctx context.Context, r Retention) error {
	return d.ApplyRetentionPolicies(ctx, r, nil)
}
func (d *Database) ApplyRetentionPolicies(ctx context.Context, r Retention, tenants map[string]Tenant) error {
	if err := r.Validate(); err != nil {
		return err
	}
	ttl := fmt.Sprintf("toDateTime(timestamp) + INTERVAL %d DAY DELETE", r.TotalDays)

	ids := make([]string, 0, len(tenants))
	for id, t := range tenants {
		if t.RetentionDays > 0 {
			if !tenantPattern.MatchString(id) || t.RetentionDays > r.TotalDays {
				return fmt.Errorf("invalid retention policy for tenant")
			}
			if t.RetentionDays < r.TotalDays {
				ids = append(ids, id)
			}
		}
	}
	sort.Strings(ids)
	if r.Tiered {
		if err := d.Conn.Exec(ctx, "ALTER TABLE events MODIFY SETTING storage_policy = 'hot_cold'"); err != nil {
			return err
		}
		ttl = fmt.Sprintf("toDateTime(timestamp) + INTERVAL %d DAY TO VOLUME 'cold', %s", r.HotDays, ttl)
	}
	raw := []string{ttl}
	counts := []string{fmt.Sprintf("hour + INTERVAL %d DAY DELETE", r.TotalDays)}
	for _, id := range ids {
		days := tenants[id].RetentionDays
		raw = append(raw, fmt.Sprintf("toDateTime(timestamp) + INTERVAL %d DAY DELETE WHERE tenant = '%s'", days, id))
		counts = append(counts, fmt.Sprintf("hour + INTERVAL %d DAY DELETE WHERE tenant = '%s'", days, id))
	}
	if err := d.Conn.Exec(ctx, "ALTER TABLE events MODIFY TTL "+strings.Join(raw, ", ")); err != nil {
		return err
	}
	return d.Conn.Exec(ctx, "ALTER TABLE counts_hourly MODIFY TTL "+strings.Join(counts, ", "))
}

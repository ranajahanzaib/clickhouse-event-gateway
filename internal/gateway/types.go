package gateway

import (
	"encoding/json"
	"fmt"
	"regexp"
	"time"
)

type Event struct {
	ID         string          `json:"event_id"`
	Stream     string          `json:"stream"`
	Type       string          `json:"event_type"`
	Version    uint32          `json:"schema_version"`
	Time       time.Time       `json:"timestamp"`
	Properties json.RawMessage `json:"properties"`
}
type Record struct {
	Event
	Tenant string
}

var namePattern = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_]{0,63}$`)

func (e Event) Validate(now time.Time, late, future time.Duration) error {
	if e.ID == "" || len(e.ID) > 128 || !namePattern.MatchString(e.Stream) || !namePattern.MatchString(e.Type) || e.Version == 0 {
		return fmt.Errorf("invalid event identity")
	}
	if e.Time.IsZero() || e.Time.Before(now.Add(-late)) || e.Time.After(now.Add(future)) {
		return fmt.Errorf("timestamp outside allowed window")
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal(e.Properties, &obj) != nil || obj == nil {
		return fmt.Errorf("properties must be an object")
	}
	return nil
}

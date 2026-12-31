package gateway

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"time"
	"unicode/utf8"
)

type Token struct {
	ID      string    `json:"id"`
	Tenant  string    `json:"tenant"`
	Scope   string    `json:"scope"`
	Digest  string    `json:"digest"`
	Expires time.Time `json:"expires,omitempty"`
	Revoked bool      `json:"revoked,omitempty"`
}
type Tenant struct {
	ID            string   `json:"id"`
	Name          string   `json:"name,omitempty"`
	Disabled      bool     `json:"disabled,omitempty"`
	Streams       []string `json:"streams,omitempty"`
	IngestRate    float64  `json:"ingest_rate,omitempty"`
	IngestBurst   float64  `json:"ingest_burst,omitempty"`
	QueryRate     float64  `json:"query_rate,omitempty"`
	QueryBurst    float64  `json:"query_burst,omitempty"`
	RetentionDays int      `json:"retention_days,omitempty"`
}
type Schema struct {
	Stream  string           `json:"stream"`
	Version uint32           `json:"version"`
	Fields  map[string]Field `json:"fields"`
}
type Field struct {
	Minimum   *float64         `json:"minimum,omitempty"`
	Maximum   *float64         `json:"maximum,omitempty"`
	MinLength *int             `json:"min_length,omitempty"`
	MaxLength *int             `json:"max_length,omitempty"`
	Type      string           `json:"type"`
	Required  bool             `json:"required,omitempty"`
	Enum      []string         `json:"enum,omitempty"`
	Items     *Field           `json:"items,omitempty"`
	Fields    map[string]Field `json:"fields,omitempty"`
}
type Metadata struct {
	Tenants map[string]Tenant   `json:"tenants"`
	Tokens  []Token             `json:"tokens,omitempty"`
	Schemas map[string][]Schema `json:"schemas"`
}

func (t Tenant) Allows(stream string) bool {
	if len(t.Streams) == 0 {
		return true
	}
	for _, s := range t.Streams {
		if s == stream {
			return true
		}
	}
	return false
}

func Load(path string) (*Metadata, error) {
	m := &Metadata{Tenants: map[string]Tenant{}, Schemas: map[string][]Schema{}}
	b, e := os.ReadFile(path)
	if os.IsNotExist(e) {
		return m, nil
	}
	if e != nil {
		return nil, e
	}
	e = json.Unmarshal(b, m)
	return m, e
}
func (m *Metadata) Save(path string) error {
	b, e := json.MarshalIndent(m, "", "  ")
	if e != nil {
		return e
	}
	f, e := os.CreateTemp(filepath.Dir(path), ".metadata-*")
	if e != nil {
		return e
	}
	defer os.Remove(f.Name())
	if _, e = f.Write(b); e == nil {
		e = f.Sync()
	}
	ce := f.Close()
	if e != nil {
		return e
	}
	if ce != nil {
		return ce
	}
	return os.Rename(f.Name(), path)
}
func randomHex(n int) (string, error) {
	b := make([]byte, n)
	_, e := rand.Read(b)
	return hex.EncodeToString(b), e
}
func (m *Metadata) Issue(tenant, scope string) (string, error) {
	if t, ok := m.Tenants[tenant]; !ok || t.Disabled {
		return "", fmt.Errorf("unknown tenant")
	}
	if scope != "ingest" && scope != "read" && scope != "admin" {
		return "", fmt.Errorf("invalid scope")
	}
	secret, e := randomHex(32)
	if e != nil {
		return "", e
	}
	id, e := randomHex(8)
	if e != nil {
		return "", e
	}
	h := sha256.Sum256([]byte(secret))
	m.Tokens = append(m.Tokens, Token{ID: id, Tenant: tenant, Scope: scope, Digest: hex.EncodeToString(h[:])})
	return secret, nil
}
func (m *Metadata) Authenticate(secret, scope string) (string, bool) {
	h := sha256.Sum256([]byte(secret))
	digest := hex.EncodeToString(h[:])
	for _, t := range m.Tokens {
		if subtle.ConstantTimeCompare([]byte(digest), []byte(t.Digest)) == 1 {
			tenant, ok := m.Tenants[t.Tenant]
			return t.Tenant, ok && !tenant.Disabled && !t.Revoked && (t.Expires.IsZero() || time.Now().Before(t.Expires)) && (t.Scope == scope || t.Scope == "admin")
		}
	}
	return "", false
}
func (m *Metadata) Validate(tenant string, e Event) error {
	schemas := m.Schemas[tenant+"/"+e.Stream]
	for _, s := range schemas {
		if s.Version == e.Version {
			var v map[string]any
			if err := json.Unmarshal(e.Properties, &v); err != nil {
				return err
			}
			return validateFields(s.Fields, v)
		}
	}
	return fmt.Errorf("unknown schema version")
}
func validateFields(fields map[string]Field, v map[string]any) error {
	for key := range v {
		if _, ok := fields[key]; !ok {
			return fmt.Errorf("unknown field %s", key)
		}
	}
	for k, f := range fields {
		x, ok := v[k]
		if !ok {
			if f.Required {
				return fmt.Errorf("missing %s", k)
			}
			continue
		}
		if err := validateValue(f, x); err != nil {
			return fmt.Errorf("%s: %w", k, err)
		}
	}
	return nil
}
func validateValue(f Field, x any) error {
	switch f.Type {
	case "string":
		if _, ok := x.(string); !ok {
			return fmt.Errorf("expected string")
		}
	case "number":
		if _, ok := x.(float64); !ok {
			return fmt.Errorf("expected number")
		}
	case "boolean":
		if _, ok := x.(bool); !ok {
			return fmt.Errorf("expected boolean")
		}
	case "object":
		v, ok := x.(map[string]any)
		if !ok {
			return fmt.Errorf("expected object")
		}
		return validateFields(f.Fields, v)
	case "array":
		v, ok := x.([]any)
		if !ok || f.Items == nil {
			return fmt.Errorf("invalid array")
		}
		for _, item := range v {
			if e := validateValue(*f.Items, item); e != nil {
				return e
			}
		}
	default:
		return fmt.Errorf("unknown type")
	}
	if n, ok := x.(float64); ok {
		if f.Minimum != nil && n < *f.Minimum || f.Maximum != nil && n > *f.Maximum {
			return fmt.Errorf("number outside bounds")
		}
	}
	length := -1
	switch v := x.(type) {
	case string:
		length = utf8.RuneCountInString(v)
	case []any:
		length = len(v)
	}
	if length >= 0 && (f.MinLength != nil && length < *f.MinLength || f.MaxLength != nil && length > *f.MaxLength) {
		return fmt.Errorf("length outside bounds")
	}
	if len(f.Enum) > 0 {
		str, ok := x.(string)
		if !ok {
			return fmt.Errorf("enum requires string")
		}
		for _, a := range f.Enum {
			if a == str {
				return nil
			}
		}
		return fmt.Errorf("not in enum")
	}
	return nil
}
func Compatible(old, next Schema) bool {
	for k, f := range old.Fields {
		n, ok := next.Fields[k]
		if !ok || f.Type != n.Type || (!f.Required && n.Required) {
			return false
		}
		a, _ := json.Marshal(f)
		b, _ := json.Marshal(n)
		if string(a) != string(b) {
			return false
		}
	}
	for k, f := range next.Fields {
		if _, ok := old.Fields[k]; !ok && f.Required {
			return false
		}
	}
	return true
}

func ValidateSchema(s Schema) error {
	if !namePattern.MatchString(s.Stream) || s.Version == 0 || s.Fields == nil {
		return fmt.Errorf("invalid schema identity")
	}
	var check func(Field, int) error
	check = func(f Field, depth int) error {
		if depth > 16 {
			return fmt.Errorf("schema nesting too deep")
		}
		if f.Minimum != nil && f.Maximum != nil && *f.Minimum > *f.Maximum {
			return fmt.Errorf("invalid numeric bounds")
		}
		if (f.Minimum != nil || f.Maximum != nil) && f.Type != "number" {
			return fmt.Errorf("numeric bounds require number")
		}
		if f.MinLength != nil && *f.MinLength < 0 || f.MaxLength != nil && *f.MaxLength < 0 || f.MinLength != nil && f.MaxLength != nil && *f.MinLength > *f.MaxLength {
			return fmt.Errorf("invalid length bounds")
		}
		if (f.MinLength != nil || f.MaxLength != nil) && f.Type != "string" && f.Type != "array" {
			return fmt.Errorf("length bounds require string or array")
		}
		switch f.Type {
		case "string", "number", "boolean":
		case "object":
			for k, v := range f.Fields {
				if !namePattern.MatchString(k) {
					return fmt.Errorf("invalid field name")
				}
				if e := check(v, depth+1); e != nil {
					return e
				}
			}
		case "array":
			if f.Items == nil {
				return fmt.Errorf("array requires items")
			}
			return check(*f.Items, depth+1)
		default:
			return fmt.Errorf("unknown field type %q", f.Type)
		}
		if len(f.Enum) > 0 && f.Type != "string" {
			return fmt.Errorf("enum requires string")
		}
		return nil
	}
	for k, f := range s.Fields {
		if !namePattern.MatchString(k) {
			return fmt.Errorf("invalid field name")
		}
		if e := check(f, 0); e != nil {
			return e
		}
	}
	return nil
}

// CompatibleApproved permits widening string enums when explicitly approved.
func CompatibleApproved(old, next Schema) bool {
	adjusted := next
	adjusted.Fields = make(map[string]Field, len(next.Fields))
	for k, v := range next.Fields {
		prior, ok := old.Fields[k]
		if ok && prior.Type == "string" && len(prior.Enum) > 0 && len(v.Enum) > 0 {
			values := map[string]bool{}
			for _, x := range v.Enum {
				values[x] = true
			}
			for _, x := range prior.Enum {
				if !values[x] {
					return false
				}
			}
			v.Enum = prior.Enum
		}
		adjusted.Fields[k] = v
	}
	if !reflect.DeepEqual(old.Stream, next.Stream) {
		return false
	}
	return Compatible(old, adjusted)
}

var tenantPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

func ValidTenantID(id string) bool { return tenantPattern.MatchString(id) }

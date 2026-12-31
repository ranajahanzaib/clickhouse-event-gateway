package gateway

import (
	"context"
	"crypto/sha256"
	"embed"
	"fmt"
	"strings"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
)

//go:embed sql/*.sql
var migrations embed.FS

var migrationNames = []string{"001.sql", "002.sql", "003.sql", "004.sql", "005.sql"}

type Database struct{ Conn ch.Conn }

func Open(ctx context.Context, addr, database, user, password string) (*Database, error) {
	c, err := ch.Open(&ch.Options{Addr: []string{addr}, Auth: ch.Auth{Database: database, Username: user, Password: password}, DialTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second, MaxOpenConns: 8, MaxIdleConns: 4})
	if err != nil {
		return nil, err
	}
	if err = c.Ping(ctx); err != nil {
		c.Close()
		return nil, err
	}
	return &Database{c}, nil
}
func (d *Database) Migrate(ctx context.Context) error {
	// ClickHouse serializes CREATE TABLE for a given name across migration clients.
	if err := d.Conn.Exec(ctx, "CREATE TABLE gateway_migration_lock (owner String) ENGINE=TinyLog"); err != nil {
		return fmt.Errorf("migration lock unavailable; inspect gateway_migration_lock: %w", err)
	}
	defer func() {
		cleanup, c := context.WithTimeout(context.Background(), 10*time.Second)
		defer c()
		_ = d.Conn.Exec(cleanup, "DROP TABLE gateway_migration_lock")
	}()

	if err := d.Conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS gateway_migrations (id String, checksum String, applied_at DateTime64(3), status String) ENGINE=ReplacingMergeTree(applied_at) ORDER BY id`); err != nil {
		return err
	}
	for _, name := range migrationNames {
		b, err := migrations.ReadFile("sql/" + name)
		if err != nil {
			return err
		}
		sum := fmt.Sprintf("%x", sha256.Sum256(b))
		var previous string
		if err = d.Conn.QueryRow(ctx, "SELECT argMax(checksum, applied_at) FROM gateway_migrations WHERE id=?", name).Scan(&previous); err != nil {
			return err
		}
		if previous != "" {
			if previous != sum {
				return fmt.Errorf("migration %s checksum changed", name)
			}
			continue
		}
		// Migration statements are idempotent, including the TTL-independent settings changes.
		if err = d.Conn.Exec(ctx, string(b)); err != nil {
			return fmt.Errorf("migration %s: %w", name, err)
		}
		if err = d.Conn.Exec(ctx, "INSERT INTO gateway_migrations (id,checksum,applied_at,status) VALUES (?,?,now64(3),'applied')", name, sum); err != nil {
			return err
		}
	}
	return nil
}
func (d *Database) Insert(ctx context.Context, events []Record) error {
	b, err := d.Conn.PrepareBatch(ctx, "INSERT INTO events (tenant, stream, event_id, event_type, schema_version, timestamp, payload)")
	if err != nil {
		return err
	}
	for _, e := range events {
		if err = b.Append(e.Tenant, e.Stream, e.ID, e.Type, e.Version, e.Time, string(e.Properties)); err != nil {
			b.Abort()
			return err
		}
	}
	return b.Send()
}

type MigrationStatus struct {
	ID        string    `json:"id"`
	Checksum  string    `json:"checksum"`
	Status    string    `json:"status"`
	Notes     string    `json:"notes,omitempty"`
	AppliedAt time.Time `json:"applied_at,omitempty"`
}

func (d *Database) MigrationStatus(ctx context.Context) ([]MigrationStatus, error) {
	var exists uint8
	if err := d.Conn.QueryRow(ctx, "EXISTS TABLE gateway_migrations").Scan(&exists); err != nil {
		return nil, err
	}
	applied := map[string]MigrationStatus{}
	if exists != 0 {
		rows, err := d.Conn.Query(ctx, "SELECT id,checksum,status,applied_at FROM gateway_migrations FINAL")
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var v MigrationStatus
			if err = rows.Scan(&v.ID, &v.Checksum, &v.Status, &v.AppliedAt); err != nil {
				rows.Close()
				return nil, err
			}
			applied[v.ID] = v
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
	}
	result := []MigrationStatus{}
	for _, name := range migrationNames {
		b, err := migrations.ReadFile("sql/" + name)
		if err != nil {
			return nil, err
		}
		sum := fmt.Sprintf("%x", sha256.Sum256(b))
		v, ok := applied[name]
		if !ok {
			v = MigrationStatus{ID: name, Checksum: sum, Status: "pending"}
		} else if !strings.EqualFold(v.Checksum, sum) {
			v.Status = "checksum_mismatch"
		}
		v.Notes = "Single-node schema migration"
		result = append(result, v)
	}
	return result, nil
}

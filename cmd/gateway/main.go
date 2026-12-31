package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/ranajahanzaib/clickhouse-event-gateway/internal/gateway"
)

func env(k, d string) string {
	if s := os.Getenv(k); s != "" {
		return s
	}
	return d
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	if len(os.Args) < 2 {
		return fmt.Errorf("usage: gateway serve|init|version|tenant|token|schema|migrate|status|doctor")
	}
	args := os.Args[1:]
	if args[0] == "help" || args[0] == "--help" || args[0] == "-h" {
		fmt.Println("gateway <command> [operation] [flags]\n\nCommands\n  serve, init, version, config validate, doctor, status\n  tenant list|create|update\n  token list|create|revoke\n  schema list|create|evolve|validate|diff\n  views list|create|backfill\n  retention status|inspect|apply|simulate\n  migrate status|up\n  benchmark\n  completion bash|zsh\n\nUse gateway <command> --help for flags.")
		return nil
	}
	if args[0] == "completion" {
		if len(args) != 2 {
			return fmt.Errorf("completion bash|zsh")
		}
		words := "serve init version config doctor status tenant token schema views retention migrate benchmark completion"
		switch args[1] {
		case "bash":
			fmt.Printf("complete -W '%s' gateway\n", words)
		case "zsh":
			fmt.Printf("_gateway() { _arguments '1:command:(%s)'; }\ncompdef _gateway gateway\n", words)
		default:
			return fmt.Errorf("unsupported shell")
		}
		return nil
	}
	cmd := args[0]
	args = args[1:]
	if cmd == "version" {
		fmt.Println("gateway 0.1.0")
		return nil
	}
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	output := fs.String("output", "json", "list output: json or table")
	config := fs.String("config", "", "JSON configuration file")
	meta := fs.String("metadata", env("GATEWAY_METADATA", "gateway-metadata.json"), "metadata file")
	addr := fs.String("listen", env("GATEWAY_LISTEN", "127.0.0.1:8080"), "HTTP listen address")
	tenant := fs.String("tenant", "", "tenant ID")
	expires := fs.Duration("expires-in", 0, "token lifetime, zero means no expiration")
	scope := fs.String("scope", "read", "token scope")
	fromTime := fs.String("from-time", "", "backfill start RFC3339")
	toTime := fs.String("to-time", "", "backfill end RFC3339")
	approve := fs.Bool("approve-compatible", false, "approve compatible enum expansion")
	benchMode := fs.String("mode", "http", "benchmark mode: http, native-row, native-batch")
	benchEvents := fs.Int64("events", 1000000, "benchmark event count")
	benchBatch := fs.Int("batch", 500, "benchmark batch size")
	benchSeed := fs.Int64("seed", 42, "benchmark seed")
	benchURL := fs.String("url", "http://127.0.0.1:8080/v1/events/batch", "benchmark endpoint")
	eventFile := fs.String("event", "", "event JSON file")
	fromVersion := fs.Int("from", 1, "source schema version")
	toVersion := fs.Int("to", 2, "target schema version")
	eps := fs.Float64("events-per-second", 0, "estimated ingestion rate")
	eventBytes := fs.Float64("event-bytes", 0, "logical bytes per event")
	compression := fs.Float64("compression", 1, "logical to stored compression ratio")
	hotPrice := fs.Float64("hot-price", 0, "hot cost per GiB-month")
	coldPrice := fs.Float64("cold-price", 0, "cold cost per GiB-month")
	requests := fs.Float64("requests-per-month", 0, "estimated object requests per month")
	requestPrice := fs.Float64("request-price", 0, "cost per million object requests")
	days := fs.Int("days", 365, "retention simulation days")
	file := fs.String("file", "", "schema file")
	schemaFile := fs.String("schema", "", "schema JSON file for validation")
	// Parse flags independently of positional command arguments.
	var flags, positional []string
	for i := 0; i < len(args); i++ {
		if strings.HasPrefix(args[i], "-") {
			flags = append(flags, args[i])
			isBool := false
			if f := fs.Lookup(strings.TrimLeft(args[i], "-")); f != nil {
				if v, ok := f.Value.(interface{ IsBoolFlag() bool }); ok {
					isBool = v.IsBoolFlag()
				}
			}
			if !isBool && !strings.Contains(args[i], "=") && i+1 < len(args) {
				i++
				flags = append(flags, args[i])
			}
		} else {
			positional = append(positional, args[i])
		}
	}
	args = append(flags, positional...)
	if err := fs.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return nil
		}
		return err
	}
	rest := fs.Args()
	cfg, err := gateway.ReadConfig(*config)
	if err != nil {
		return err
	}
	if value := os.Getenv("GATEWAY_LISTEN"); value != "" {
		cfg.Listen = value
	}
	if value := os.Getenv("GATEWAY_METADATA"); value != "" {
		cfg.Metadata = value
	}
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "metadata":
			cfg.Metadata = *meta
		case "listen":
			cfg.Listen = *addr
		}
	})
	*meta = cfg.Metadata
	*addr = cfg.Listen
	if cmd == "benchmark" {
		if *benchMode != "http" {
			size := *benchBatch
			if *benchMode == "native-row" {
				size = 1
			} else if *benchMode != "native-batch" {
				return fmt.Errorf("invalid benchmark mode")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			db, e := gateway.Open(ctx, env("CLICKHOUSE_ADDR", "127.0.0.1:9000"), env("CLICKHOUSE_DATABASE", "default"), env("CLICKHOUSE_USER", "default"), os.Getenv("CLICKHOUSE_PASSWORD"))
			cancel()
			if e != nil {
				return e
			}
			defer db.Conn.Close()
			result, e := gateway.NativeBenchmark(context.Background(), db, *tenant, *benchEvents, size, *benchSeed)
			if e != nil {
				return e
			}
			return json.NewEncoder(os.Stdout).Encode(result)
		}

		result, err := gateway.Benchmark(context.Background(), *benchURL, os.Getenv("GATEWAY_TOKEN"), *benchEvents, *benchBatch, *benchSeed)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(result)
	}
	if cmd == "config" {
		fmt.Println("configuration valid")
		return nil
	}
	if cmd == "tenant" || cmd == "token" || cmd == "schema" || cmd == "init" {
		lock := *meta + ".lock"
		if err := os.Mkdir(lock, 0700); err != nil {
			return fmt.Errorf("metadata lock: %w", err)
		}
		defer os.Remove(lock)
	}
	m, err := gateway.Load(*meta)
	if err != nil {
		return err
	}
	save := func() error { return m.Save(*meta) }
	switch cmd {
	case "tenant":
		if len(rest) < 1 {
			return fmt.Errorf("tenant create ID | list")
		}
		switch rest[0] {
		case "list":
			if *output == "table" {
				rows := [][]string{}
				for _, t := range m.Tenants {
					rows = append(rows, []string{t.ID, t.Name, fmt.Sprint(t.Disabled)})
				}
				return printTable([]string{"ID", "NAME", "DISABLED"}, rows)
			}
			return json.NewEncoder(os.Stdout).Encode(m.Tenants)
		case "update":
			if len(rest) != 2 {
				return fmt.Errorf("tenant update ID --file policy.json")
			}
			existing, ok := m.Tenants[rest[1]]
			if !ok {
				return fmt.Errorf("unknown tenant")
			}
			if *file == "" {
				*file = *schemaFile
			}
			b, e := os.ReadFile(*file)
			if e != nil {
				return e
			}
			if e = json.Unmarshal(b, &existing); e != nil {
				return e
			}
			if existing.ID != rest[1] || existing.IngestRate < 0 || existing.IngestBurst < 0 || existing.QueryRate < 0 || existing.QueryBurst < 0 || existing.RetentionDays < 0 || existing.RetentionDays > 36500 {
				return fmt.Errorf("invalid tenant policy")
			}
			m.Tenants[rest[1]] = existing
			return save()
		case "create":
			if len(rest) != 2 || !gateway.ValidTenantID(rest[1]) {
				return fmt.Errorf("invalid tenant")
			}
			if _, ok := m.Tenants[rest[1]]; ok {
				return fmt.Errorf("tenant exists")
			}
			m.Tenants[rest[1]] = gateway.Tenant{ID: rest[1], Name: rest[1]}
			return save()
		}
		return fmt.Errorf("unknown tenant command")
	case "token":
		if len(rest) == 0 {
			return fmt.Errorf("token create --tenant ID --scope read | revoke ID")
		}
		switch rest[0] {
		case "create":
			secret, e := m.Issue(*tenant, *scope)
			if e != nil {
				return e
			}
			if *expires < 0 {
				return fmt.Errorf("invalid token lifetime")
			}
			if *expires > 0 {
				m.Tokens[len(m.Tokens)-1].Expires = time.Now().Add(*expires)
			}
			if e = save(); e != nil {
				return e
			}
			fmt.Println(secret)
			return nil
		case "list":
			type publicToken struct {
				ID, Tenant, Scope string
				Revoked           bool
			}
			out := []publicToken{}
			for _, t := range m.Tokens {
				out = append(out, publicToken{t.ID, t.Tenant, t.Scope, t.Revoked})
			}
			if *output == "table" {
				rows := [][]string{}
				for _, t := range out {
					rows = append(rows, []string{t.ID, t.Tenant, t.Scope, fmt.Sprint(t.Revoked)})
				}
				return printTable([]string{"ID", "TENANT", "SCOPE", "REVOKED"}, rows)
			}
			return json.NewEncoder(os.Stdout).Encode(out)
		case "revoke":
			if len(rest) != 2 {
				return fmt.Errorf("token ID required")
			}
			for i := range m.Tokens {
				if m.Tokens[i].ID == rest[1] {
					m.Tokens[i].Revoked = true
					return save()
				}
			}
			return fmt.Errorf("token not found")
		}
		return fmt.Errorf("unknown token command")
	case "schema":
		if len(rest) == 0 {
			return fmt.Errorf("schema list|create|evolve")
		}
		if rest[0] == "list" {
			return json.NewEncoder(os.Stdout).Encode(m.Schemas)
		}
		if rest[0] == "validate" {
			b, e := os.ReadFile(*file)
			if e != nil {
				return e
			}
			var schema gateway.Schema
			if e = json.Unmarshal(b, &schema); e != nil {
				return e
			}
			if e = gateway.ValidateSchema(schema); e != nil {
				return e
			}
			b, e = os.ReadFile(*eventFile)
			if e != nil {
				return e
			}
			var event gateway.Event
			if e = json.Unmarshal(b, &event); e != nil {
				return e
			}
			m.Schemas["validation/"+schema.Stream] = []gateway.Schema{schema}
			if e = m.Validate("validation", event); e != nil {
				return e
			}
			fmt.Println("schema validation passed")
			return nil
		}
		if rest[0] == "diff" {
			if len(rest) != 2 {
				return fmt.Errorf("schema diff STREAM --tenant ID --from N --to N")
			}
			var a, b *gateway.Schema
			for _, v := range m.Schemas[*tenant+"/"+rest[1]] {
				v := v
				if int(v.Version) == *fromVersion {
					a = &v
				}
				if int(v.Version) == *toVersion {
					b = &v
				}
			}
			if a == nil || b == nil {
				return fmt.Errorf("schema version not found")
			}
			return json.NewEncoder(os.Stdout).Encode(map[string]any{"compatible": gateway.Compatible(*a, *b), "from": a, "to": b})
		}
		if rest[0] != "create" && rest[0] != "evolve" {
			return fmt.Errorf("unknown schema command")
		}
		if _, ok := m.Tenants[*tenant]; !ok {
			return fmt.Errorf("unknown tenant")
		}
		b, e := os.ReadFile(*file)
		if e != nil {
			return e
		}
		var s gateway.Schema
		if e = json.Unmarshal(b, &s); e != nil {
			return e
		}
		if err := gateway.ValidateSchema(s); err != nil {
			return err
		}
		if len(rest) > 2 || len(rest) == 2 && rest[1] != s.Stream {
			return fmt.Errorf("stream argument does not match schema")
		}
		key := *tenant + "/" + s.Stream
		old := m.Schemas[key]
		if rest[0] == "evolve" && len(old) == 0 {
			return fmt.Errorf("schema not found")
		}
		if rest[0] == "create" && len(old) > 0 {
			return fmt.Errorf("schema exists")
		}
		compatible := true
		if len(old) > 0 {
			prior := old[len(old)-1]
			compatible = gateway.Compatible(prior, s)
			if *approve {
				compatible = gateway.CompatibleApproved(prior, s)
			}
		}
		if len(old) > 0 && (s.Version != old[len(old)-1].Version+1 || !compatible) {
			return fmt.Errorf("incompatible schema")
		}
		m.Schemas[key] = append(old, s)
		return save()
	case "init":
		if _, e := os.Stat(*meta); os.IsNotExist(e) {
			return save()
		}
		return nil
	}
	if cmd == "retention" && len(rest) > 0 && rest[0] == "simulate" {
		if *days < 1 || *days > 36500 {
			return fmt.Errorf("invalid days")
		}
		if *compression <= 0 || *eps < 0 || *eventBytes < 0 || *hotPrice < 0 || *coldPrice < 0 || *requests < 0 || *requestPrice < 0 {
			return fmt.Errorf("invalid estimate inputs")
		}
		hotDays := *days
		if cfg.Retention.Tiered {
			hotDays = min(*days, cfg.Retention.HotDays)
		}
		coldDays := *days - hotDays
		perDay := *eps * 86400 * *eventBytes / *compression / (1 << 30)
		hotGiB, coldGiB := perDay*float64(hotDays), perDay*float64(coldDays)
		return json.NewEncoder(os.Stdout).Encode(map[string]any{"estimate": true, "days": *days, "hot_days": hotDays, "cold_days": coldDays, "hot_gib": hotGiB, "cold_gib": coldGiB, "monthly_cost": hotGiB**hotPrice + coldGiB**coldPrice + *requests/1000000**requestPrice})
	}
	if cmd != "serve" && cmd != "migrate" && cmd != "status" && cmd != "doctor" && cmd != "retention" && cmd != "views" {
		return fmt.Errorf("unknown command %s", cmd)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	db, err := gateway.Open(ctx, env("CLICKHOUSE_ADDR", "127.0.0.1:9000"), env("CLICKHOUSE_DATABASE", "default"), env("CLICKHOUSE_USER", "default"), os.Getenv("CLICKHOUSE_PASSWORD"))
	cancel()
	if err != nil {
		return err
	}
	defer db.Conn.Close()
	if cmd == "views" {
		if len(rest) == 0 {
			return fmt.Errorf("views list|create|backfill")
		}
		if rest[0] == "list" || rest[0] == "status" {
			rows, err := db.Conn.Query(context.Background(), "SELECT name, engine FROM system.tables WHERE database=currentDatabase() AND startsWith(name, 'gateway_mv_') ORDER BY name")
			if err != nil {
				return err
			}
			defer rows.Close()
			out := []map[string]string{}
			for rows.Next() {
				var name, engine string
				if err = rows.Scan(&name, &engine); err != nil {
					return err
				}
				out = append(out, map[string]string{"name": name, "engine": engine})
			}
			if err = rows.Err(); err != nil {
				return err
			}
			return json.NewEncoder(os.Stdout).Encode(out)
		}
		b, err := os.ReadFile(*file)
		if err != nil {
			return err
		}
		var view gateway.View
		if err = json.Unmarshal(b, &view); err != nil {
			return err
		}
		switch rest[0] {
		case "create":
			return view.Create(context.Background(), db)
		case "backfill":
			from, e := time.Parse(time.RFC3339, *fromTime)
			if e != nil {
				return e
			}
			to, e := time.Parse(time.RFC3339, *toTime)
			if e != nil {
				return e
			}
			return view.Backfill(context.Background(), db, from, to)
		}
		return fmt.Errorf("unknown views command")
	}
	if cmd == "retention" {
		if len(rest) == 0 {
			return fmt.Errorf("retention status|inspect|apply|simulate")
		}
		switch rest[0] {
		case "apply":
			return db.ApplyRetentionPolicies(context.Background(), cfg.Retention, m.Tenants)
		case "status", "inspect":
			var ddl string
			if err := db.Conn.QueryRow(context.Background(), "SHOW CREATE TABLE events").Scan(&ddl); err != nil {
				return err
			}
			fmt.Println(ddl)
			return nil
		}
		return fmt.Errorf("unknown retention command")
	}
	if cmd == "migrate" {
		if len(rest) > 0 && rest[0] == "status" {
			v, e := db.MigrationStatus(context.Background())
			if e != nil {
				return e
			}
			return json.NewEncoder(os.Stdout).Encode(v)
		}
		if len(rest) > 0 && rest[0] != "up" {
			return fmt.Errorf("migrate status|up")
		}
		return db.Migrate(context.Background())
	}
	if cmd == "status" || cmd == "doctor" {
		fmt.Println("ClickHouse reachable")
		return nil
	}
	cert, key := os.Getenv("GATEWAY_TLS_CERT"), os.Getenv("GATEWAY_TLS_KEY")
	if (cert == "") != (key == "") {
		return fmt.Errorf("both GATEWAY_TLS_CERT and GATEWAY_TLS_KEY are required")
	}
	if token := os.Getenv("GATEWAY_ADMIN_TOKEN"); token != "" && len(token) < 32 {
		return fmt.Errorf("GATEWAY_ADMIN_TOKEN must contain at least 32 bytes")
	}
	bc := cfg.Batch
	b := gateway.NewBatcher(db, bc.Workers, bc.QueueRows, bc.QueueBytes, bc.TenantRows, bc.FlushRows, bc.Interval())
	b.ConfigureBytes(bc.FlushBytes, bc.TenantBytes)
	if bc.Adaptive {
		b.EnableAdaptive()
	}
	s := &gateway.Server{AdminToken: os.Getenv("GATEWAY_ADMIN_TOKEN"), QueryLimiter: gateway.NewLimiter(cfg.Limits.QueryRate, cfg.Limits.QueryBurst, cfg.Limits.Concurrent), LateWindow: time.Duration(cfg.Limits.LateHours) * time.Hour, FutureWindow: time.Duration(cfg.Limits.FutureSeconds) * time.Second, DB: db, Batch: b, Meta: m, MetadataPath: *meta, Limiter: gateway.NewLimiter(cfg.Limits.Rate, cfg.Limits.Burst, cfg.Limits.Concurrent)}
	srv := &http.Server{Addr: *addr, Handler: s.Handler(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second, WriteTimeout: 45 * time.Second, IdleTimeout: 60 * time.Second}
	// Profiling uses a separate listener and requires an explicit secret.
	var profiler *http.Server
	if listen := os.Getenv("GATEWAY_PROFILE_LISTEN"); listen != "" {
		token := os.Getenv("GATEWAY_PROFILE_TOKEN")
		if len(token) < 32 {
			return fmt.Errorf("profiling requires GATEWAY_PROFILE_TOKEN of at least 32 bytes")
		}
		mux := http.NewServeMux()
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
		profiler = &http.Server{Addr: listen, ReadHeaderTimeout: 5 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
				http.Error(w, "unauthorized", 401)
				return
			}
			mux.ServeHTTP(w, r)
		})}
		go func() {
			if err := profiler.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				slog.Error("profiling listener failed", "error", err)
			}
		}()
	}
	stop, done := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer done()
	go s.PollStorage(stop)
	errs := make(chan error, 1)
	go func() {
		if cert, key := os.Getenv("GATEWAY_TLS_CERT"), os.Getenv("GATEWAY_TLS_KEY"); cert != "" && key != "" {
			errs <- srv.ListenAndServeTLS(cert, key)
		} else {
			errs <- srv.ListenAndServe()
		}
	}()
	slog.Info("gateway listening", "address", *addr)
	select {
	case err = <-errs:
	case <-stop.Done():
	}
	shutdown, c := context.WithTimeout(context.Background(), 40*time.Second)
	defer c()
	if e := srv.Shutdown(shutdown); e != nil {
		_ = srv.Close()
		err = e
	}
	if profiler != nil {
		_ = profiler.Shutdown(shutdown)
	}
	if e := b.CloseContext(shutdown); e != nil {
		return e
	}
	if err == http.ErrServerClosed {
		return nil
	}
	return err
}

func printTable(headers []string, rows [][]string) error {
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, strings.Join(headers, "\t"))
	for _, row := range rows {
		fmt.Fprintln(w, strings.Join(row, "\t"))
	}
	return w.Flush()
}

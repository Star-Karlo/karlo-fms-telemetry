// Command telmigrate moves the telemetry database from Tiger Cloud Timescale
// to RDS Postgres, from inside the VPC.
//
//	telmigrate schema            apply the RDS schema (db/rds/schema.sql, embedded) to DST_DSN
//	telmigrate copy [days]       stream every table SRC_DSN -> DST_DSN; hypertables day by day
//	telmigrate verify [days]     row counts on both sides
//	telmigrate role              set telemetry_app's password from APP_DSN (the URL the services will use)
//	telmigrate catchup FROM TO   AFTER cutover: append rows Tiger received in [FROM,TO) (RFC3339) that RDS lacks
//	telmigrate indexes           build the forward-geocoding trigram indexes CONCURRENTLY on DST_DSN (safe on a live DB)
//	telmigrate routecache        create the routing cache's table + indexes only (safe on a live DB)
//	telmigrate dashcamobd        create the dashcam OBD table only (safe on a live DB)
//	telmigrate dashcamcontrol    create the dashcam control tables only: jobs, targets, audit log (safe on a live DB)
//	telmigrate trackersettings   create the tracker settings tables only: jobs, targets (safe on a live DB)
//	telmigrate coverindex        build idx_tel_imei_history on every telemetry partition CONCURRENTLY, then vacuum each (safe on a live DB, re-runnable)
//
// Streaming COPY, one table at a time, and the two hypertables one DAY at a
// time. A day is ~1.7 M rows; streaming keeps memory flat regardless, and
// per-day bounds mean a failure part-way costs one day's re-copy, not the
// whole week. Each day is written inside a transaction that first deletes
// that day on the destination, so a re-run converges rather than duplicating.
//
// Rides in the ingest image (distroless): no psql, no pg_dump — and Tiger runs
// PostgreSQL 18, which a client-side pg_dump 17 refuses anyway. Reads on the
// source decompress Timescale chunks transparently; the destination sees
// plain rows and routes them to the right daily partition.
package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/karlo/fms/db/rds"
)

// tables, in dependency order. The two hypertables go last and day by day.
var plainTables = []string{
	"tenants", "ingest_key", "device_generation", "geofences",
	"kelurahan", "road", "coverage_grid", "coverage_signal", "coverage_rollup_log",
	"green_driving_events", "dashcam_alarms", "vehicle_day",
	"latest", "mobile_latest",
}
var dayTables = []string{"telemetry", "mobile_telemetry"}

func main() {
	if len(os.Args) < 2 {
		log.Fatal("usage: telmigrate schema | copy [days] | verify [days] | indexes | routecache | dashcamobd | dashcamcontrol | trackersettings | coverindex | catchup FROM TO | role")
	}
	ctx := context.Background()
	src, dst := os.Getenv("SRC_DSN"), os.Getenv("DST_DSN")
	if dst == "" {
		log.Fatal("DST_DSN is not set")
	}
	days := 8
	if len(os.Args) > 2 {
		if n, err := strconv.Atoi(os.Args[2]); err == nil {
			days = n
		}
	}
	switch os.Args[1] {
	case "schema":
		applySchema(ctx, dst)
	case "copy":
		copyAll(ctx, src, dst, days)
	case "verify":
		verify(ctx, src, dst, days)
	case "role":
		setAppRole(ctx, dst, os.Getenv("APP_DSN"))
	case "indexes":
		buildIndexes(ctx, dst)
	case "routecache":
		createRouteCache(ctx, dst)
	case "dashcamobd":
		createDashcamOBD(ctx, dst)
	case "dashcamcontrol":
		createDashcamControl(ctx, dst)
	case "trackersettings":
		createTrackerSettings(ctx, dst)
	case "coverindex":
		buildCoverIndex(ctx, dst)
	case "catchup":
		if len(os.Args) < 4 {
			log.Fatal("usage: telmigrate catchup <from RFC3339> <to RFC3339>")
		}
		from, err1 := time.Parse(time.RFC3339, os.Args[2])
		to, err2 := time.Parse(time.RFC3339, os.Args[3])
		if err1 != nil || err2 != nil || !to.After(from) {
			log.Fatal("catchup: bad window")
		}
		catchup(ctx, src, dst, from, to)
	default:
		log.Fatalf("unknown command %q", os.Args[1])
	}
}

func connect(ctx context.Context, dsn, what string) *pgx.Conn {
	c, err := pgx.Connect(ctx, dsn)
	if err != nil {
		log.Fatalf("connect %s: %v", what, err)
	}
	return c
}

// buildIndexes creates the /search trigram indexes one statement at a time,
// CONCURRENTLY, outside any transaction. The same statements sit in
// schema.sql for a fresh database; on the LIVE one, running them inside the
// schema's single implicit transaction deadlocked against ingest (a GIN
// build takes a share lock on road/kelurahan while inserts and partition
// maintenance hold locks of their own).
func buildIndexes(ctx context.Context, dst string) {
	c := connect(ctx, dst, "dst")
	defer c.Close(ctx)
	stmts := []string{
		`CREATE EXTENSION IF NOT EXISTS pg_trgm`,
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_road_name_trgm ON road USING gin (name gin_trgm_ops)`,
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_kelurahan_kel_trgm ON kelurahan USING gin (kel_name gin_trgm_ops)`,
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_kelurahan_kec_trgm ON kelurahan USING gin (kec_name gin_trgm_ops)`,
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_kelurahan_kab_trgm ON kelurahan USING gin (kab_name gin_trgm_ops)`,
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_kelurahan_kab_bare_trgm ON kelurahan USING gin ((regexp_replace(kab_name, '^(Kota|Kabupaten) ', '')) gin_trgm_ops)`,
	}
	for _, st := range stmts {
		start := time.Now()
		if _, err := c.Exec(ctx, st); err != nil {
			log.Fatalf("%s: %v", st[:40], err)
		}
		fmt.Printf("%-60.60s %s\n", st, time.Since(start).Round(time.Second))
	}
}

// setAppRole gives telemetry_app the password carried in APP_DSN, then proves
// the URL works by connecting with it. The password reaches the task as a
// secret, never as an argument or an override.
func setAppRole(ctx context.Context, dst, appDSN string) {
	cfg, err := pgx.ParseConfig(appDSN)
	if err != nil || cfg.User == "" || cfg.Password == "" {
		log.Fatal("APP_DSN must be a full URL with user and password")
	}
	c := connect(ctx, dst, "dst")
	if _, err := c.Exec(ctx, fmt.Sprintf("ALTER ROLE %s PASSWORD %s", pgx.Identifier{cfg.User}.Sanitize(), quoteLiteral(cfg.Password))); err != nil {
		log.Fatalf("alter role: %v", err)
	}
	c.Close(ctx)
	app := connect(ctx, appDSN, "app")
	var n int
	if err := app.QueryRow(ctx, "SELECT count(*) FROM telemetry WHERE false").Scan(&n); err != nil {
		log.Fatalf("app role cannot read telemetry: %v", err)
	}
	app.Close(ctx)
	fmt.Printf("role %s: password set, connect + select ok\n", cfg.User)
}

func quoteLiteral(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

func applySchema(ctx context.Context, dst string) {
	c := connect(ctx, dst, "dst")
	defer c.Close(ctx)
	if _, err := c.Exec(ctx, rds.Schema); err != nil {
		log.Fatalf("schema: %v", err)
	}
	var n int
	_ = c.QueryRow(ctx, `SELECT count(*) FROM pg_tables WHERE schemaname='public'`).Scan(&n)
	fmt.Printf("schema applied: %d tables\n", n)
}

// createRouteCache makes just the routing cache's table and indexes.
//
// Separate from `schema` on purpose: that applies the WHOLE file in one
// statement, which on a live database means taking locks on the telemetry
// tables and, when this was last tried, a deadlock against the writer. This
// touches nothing but its own table, is idempotent, and is safe to run
// while everything else is serving.
func createRouteCache(ctx context.Context, dst string) {
	c := connect(ctx, dst, "dst")
	defer c.Close(ctx)
	const ddl = `
CREATE TABLE IF NOT EXISTS route_cache (
  key          bytea PRIMARY KEY,
  endpoint     text        NOT NULL,
  profile      text        NOT NULL,
  points       jsonb       NOT NULL,
  location_ids jsonb       NOT NULL DEFAULT '[]',
  payload      jsonb       NOT NULL,
  hits         bigint      NOT NULL DEFAULT 0,
  created_at   timestamptz NOT NULL DEFAULT now(),
  last_used_at timestamptz NOT NULL DEFAULT now(),
  expires_at   timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS route_cache_expires_idx ON route_cache (expires_at);
CREATE INDEX IF NOT EXISTS route_cache_endpoint_idx ON route_cache (endpoint, last_used_at DESC);
CREATE INDEX IF NOT EXISTS route_cache_location_ids_idx ON route_cache USING gin (location_ids);
GRANT SELECT, INSERT, UPDATE, DELETE ON route_cache TO telemetry_app;`
	if _, err := c.Exec(ctx, ddl); err != nil {
		log.Fatalf("routecache: %v", err)
	}
	var n int64
	_ = c.QueryRow(ctx, `SELECT count(*) FROM route_cache`).Scan(&n)
	fmt.Printf("route_cache ready (%d cached answers)\n", n)
}

// createDashcamOBD makes just the dashcam OBD table. Same reasoning as
// createRouteCache: touches nothing but its own table, idempotent, safe while
// ingest is serving. Must match db/migrations/0027_dashcam_obd.sql and the
// table in db/rds/schema.sql.
func createDashcamOBD(ctx context.Context, dst string) {
	c := connect(ctx, dst, "dst")
	defer c.Close(ctx)
	const ddl = `
CREATE TABLE IF NOT EXISTS dashcam_obd (
  device_id     text        NOT NULL,
  reported_at   timestamptz NOT NULL,
  engine_on     boolean,
  rpm           double precision,
  speed_kmh     double precision,
  coolant_c     double precision,
  fuel_rate     double precision,
  instant_fuel  double precision,
  supply_volts  double precision,
  mileage_total double precision,
  lat           double precision,
  lon           double precision,
  raw           jsonb,
  received_at   timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT dashcam_obd_pkey PRIMARY KEY (device_id, reported_at)
);
GRANT SELECT, INSERT, UPDATE, DELETE ON dashcam_obd TO telemetry_app;`
	if _, err := c.Exec(ctx, ddl); err != nil {
		log.Fatalf("dashcamobd: %v", err)
	}
	var n int64
	_ = c.QueryRow(ctx, `SELECT count(*) FROM dashcam_obd`).Scan(&n)
	fmt.Printf("dashcam_obd ready (%d snapshots)\n", n)
}

// createDashcamControl makes just the dashcam control tables (jobs, their
// per-camera targets, the command audit log). Same reasoning as
// createDashcamOBD. Must match db/migrations/0028_dashcam_control.sql and the
// tables in db/rds/schema.sql.
func createDashcamControl(ctx context.Context, dst string) {
	c := connect(ctx, dst, "dst")
	defer c.Close(ctx)
	const ddl = `
CREATE TABLE IF NOT EXISTS dashcam_control_jobs (
  id          text        PRIMARY KEY,
  kind        text        NOT NULL,
  payload     jsonb       NOT NULL,
  actor       text        NOT NULL,
  created_at  timestamptz NOT NULL DEFAULT now(),
  expires_at  timestamptz NOT NULL
);
CREATE TABLE IF NOT EXISTS dashcam_control_targets (
  job_id      text        NOT NULL REFERENCES dashcam_control_jobs (id) ON DELETE CASCADE,
  device_id   text        NOT NULL,
  status      text        NOT NULL DEFAULT 'pending',
  attempts    int         NOT NULL DEFAULT 0,
  last_error  text,
  result      jsonb,
  session_id  text        NOT NULL UNIQUE,
  updated_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (job_id, device_id)
);
CREATE INDEX IF NOT EXISTS dashcam_control_targets_open_idx
  ON dashcam_control_targets (status, updated_at) WHERE status IN ('pending', 'sending', 'delivering');
CREATE TABLE IF NOT EXISTS dashcam_commands (
  id          bigint      GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
  device_id   text        NOT NULL,
  kind        text        NOT NULL,
  actor       text        NOT NULL,
  job_id      text,
  request     jsonb,
  before      jsonb,
  result      jsonb,
  outcome     text        NOT NULL,
  error       text,
  created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS dashcam_commands_device_idx ON dashcam_commands (device_id, created_at DESC);
GRANT SELECT, INSERT, UPDATE, DELETE ON dashcam_control_jobs, dashcam_control_targets, dashcam_commands TO telemetry_app;
GRANT USAGE, SELECT ON SEQUENCE dashcam_commands_id_seq TO telemetry_app;`
	if _, err := c.Exec(ctx, ddl); err != nil {
		log.Fatalf("dashcamcontrol: %v", err)
	}
	var n int64
	_ = c.QueryRow(ctx, `SELECT count(*) FROM dashcam_commands`).Scan(&n)
	fmt.Printf("dashcam control tables ready (%d commands logged)\n", n)
}

// createTrackerSettings makes just the tracker settings tables. Same reasoning as
// createDashcamOBD. Must match db/migrations/0029_tracker_settings.sql and the
// tables in db/rds/schema.sql.
func createTrackerSettings(ctx context.Context, dst string) {
	c := connect(ctx, dst, "dst")
	defer c.Close(ctx)
	const ddl = `
CREATE TABLE IF NOT EXISTS tracker_setting_jobs (
  id          text        PRIMARY KEY,
  kind        text        NOT NULL,
  settings    jsonb,
  actor       text        NOT NULL,
  created_at  timestamptz NOT NULL DEFAULT now(),
  expires_at  timestamptz NOT NULL
);
CREATE TABLE IF NOT EXISTS tracker_setting_targets (
  id          bigint      GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
  job_id      text        NOT NULL REFERENCES tracker_setting_jobs (id),
  imei        text        NOT NULL,
  model       text        NOT NULL,
  params      int[]       NOT NULL,
  want        jsonb,
  status      text        NOT NULL DEFAULT 'pending',
  step        text        NOT NULL DEFAULT 'read',
  claim       text        UNIQUE,
  attempts    int         NOT NULL DEFAULT 0,
  before      jsonb,
  after       jsonb,
  last_error  text,
  updated_at  timestamptz NOT NULL DEFAULT now(),
  UNIQUE (job_id, imei)
);
CREATE INDEX IF NOT EXISTS tracker_setting_targets_imei_idx ON tracker_setting_targets (imei, id DESC);
CREATE INDEX IF NOT EXISTS tracker_setting_targets_open_idx
  ON tracker_setting_targets (imei, id) WHERE status IN ('pending', 'sending');
CREATE UNIQUE INDEX IF NOT EXISTS tracker_setting_targets_one_open_idx
  ON tracker_setting_targets (imei) WHERE status = 'sending';
GRANT SELECT, INSERT, UPDATE, DELETE ON tracker_setting_jobs, tracker_setting_targets TO telemetry_app;
GRANT USAGE, SELECT ON SEQUENCE tracker_setting_targets_id_seq TO telemetry_app;`
	if _, err := c.Exec(ctx, ddl); err != nil {
		log.Fatalf("trackersettings: %v", err)
	}
	var n int64
	_ = c.QueryRow(ctx, `SELECT count(*) FROM tracker_setting_targets`).Scan(&n)
	fmt.Printf("tracker settings tables ready (%d requests logged)\n", n)
}

// The covering index coverindex builds. coverIndexDef must match its line in
// db/rds/schema.sql: ATTACH refuses a partition index whose definition
// differs from the parent's. The partition suffix must differ from earlier
// covering indexes' (idx_tel_imei_cover used _imei_cover): IF NOT EXISTS would
// take an older index of that name as this one's and skip the build.
const (
	coverIndexName   = "idx_tel_imei_history"
	coverIndexDef    = `(imei, "time" DESC) INCLUDE (geom, speed, bearing, ignition, jalan, kecamatan, kota, provinsi)`
	coverIndexSuffix = "_imei_history"
)

// buildCoverIndex adds the covering index to the live, partitioned telemetry
// table without blocking ingest.
func buildCoverIndex(ctx context.Context, dst string) {
	c := connect(ctx, dst, "dst")
	defer c.Close(ctx)
	if err := coverIndex(ctx, c, os.Stdout); err != nil {
		log.Fatalf("coverindex: %v", err)
	}
}

// coverIndex builds the covering index one partition at a time and reports
// each to out. It returns an error if any statement fails or the parent index
// is still invalid at the end; running it again continues where it stopped.
//
// A plain CREATE INDEX on the parent would block inserts for the whole build,
// and CONCURRENTLY is refused on a partitioned table. So the parent gets an
// empty ON ONLY index (invalid until every partition is attached) and each
// partition is built CONCURRENTLY and attached. Each is then vacuumed:
// index-only scans skip the table only for pages marked all-visible, and an
// index build does not mark them.
func coverIndex(ctx context.Context, c *pgx.Conn, out io.Writer) error {
	if _, err := c.Exec(ctx, `CREATE INDEX IF NOT EXISTS `+coverIndexName+` ON ONLY telemetry `+coverIndexDef); err != nil {
		return fmt.Errorf("parent index: %w", err)
	}
	parts, err := uncoveredPartitions(ctx, c)
	if err != nil {
		return err
	}
	for _, p := range parts {
		tbl, idx := pgx.Identifier{p}.Sanitize(), pgx.Identifier{p + coverIndexSuffix}.Sanitize()

		// An interrupted CONCURRENTLY build leaves its index behind, invalid;
		// IF NOT EXISTS would then skip the rebuild and ATTACH would take it.
		var invalid bool
		if err := c.QueryRow(ctx, `SELECT coalesce((SELECT NOT indisvalid FROM pg_index WHERE indexrelid = to_regclass($1)), false)`, idx).Scan(&invalid); err != nil {
			return fmt.Errorf("%s: %w", p, err)
		}
		if invalid {
			if _, err := c.Exec(ctx, `DROP INDEX CONCURRENTLY `+idx); err != nil {
				return fmt.Errorf("%s: drop invalid index: %w", p, err)
			}
		}

		start := time.Now()
		if _, err := c.Exec(ctx, `CREATE INDEX CONCURRENTLY IF NOT EXISTS `+idx+` ON `+tbl+` `+coverIndexDef); err != nil {
			return fmt.Errorf("%s: build: %w", p, err)
		}
		if _, err := c.Exec(ctx, `ALTER INDEX `+coverIndexName+` ATTACH PARTITION `+idx); err != nil {
			return fmt.Errorf("%s: attach: %w", p, err)
		}
		built := time.Since(start)
		start = time.Now()
		if _, err := c.Exec(ctx, `VACUUM (ANALYZE) `+tbl); err != nil {
			return fmt.Errorf("%s: vacuum: %w", p, err)
		}
		fmt.Fprintf(out, "%-22s build %-6s vacuum %s\n", p, built.Round(time.Second), time.Since(start).Round(time.Second))
	}

	var valid bool
	if err := c.QueryRow(ctx, `SELECT indisvalid FROM pg_index WHERE indexrelid = $1::regclass`, coverIndexName).Scan(&valid); err != nil {
		return err
	}
	if !valid {
		left, _ := uncoveredPartitions(ctx, c)
		return fmt.Errorf("%s is still invalid; partitions without it: %s; run again", coverIndexName, strings.Join(left, ", "))
	}
	fmt.Fprintf(out, "%s: valid on %d partitions (%d built now)\n", coverIndexName, countPartitions(ctx, c), len(parts))
	return nil
}

// uncoveredPartitions lists telemetry's partitions with no index attached to
// the covering index, oldest first (the names end in YYYYMMDD).
func uncoveredPartitions(ctx context.Context, c *pgx.Conn) ([]string, error) {
	rows, err := c.Query(ctx, `
SELECT p.relname::text FROM pg_inherits i JOIN pg_class p ON p.oid = i.inhrelid
WHERE i.inhparent = 'telemetry'::regclass
  AND NOT EXISTS (
    SELECT 1 FROM pg_inherits ii JOIN pg_index x ON x.indexrelid = ii.inhrelid
    WHERE ii.inhparent = $1::regclass AND x.indrelid = p.oid)
ORDER BY p.relname`, coverIndexName)
	if err != nil {
		return nil, fmt.Errorf("list partitions: %w", err)
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func countPartitions(ctx context.Context, c *pgx.Conn) int {
	var n int
	_ = c.QueryRow(ctx, `SELECT count(*) FROM pg_inherits WHERE inhparent = 'telemetry'::regclass`).Scan(&n)
	return n
}

// columns of a table on the SOURCE, so the COPY lists them explicitly and a
// column-order difference between the two schemas cannot silently shift data.
func columns(ctx context.Context, c *pgx.Conn, table string) []string {
	rows, err := c.Query(ctx, `SELECT column_name FROM information_schema.columns WHERE table_schema='public' AND table_name=$1 ORDER BY ordinal_position`, table)
	if err != nil {
		log.Fatalf("columns %s: %v", table, err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var n string
		_ = rows.Scan(&n)
		out = append(out, pgx.Identifier{n}.Sanitize())
	}
	return out
}

// stream runs COPY TO on src and COPY FROM on dst joined by a pipe, so no row
// is ever held in memory beyond the pipe buffer.
func stream(ctx context.Context, src, dst *pgx.Conn, selectSQL, copyFromSQL string) int64 {
	pr, pw := io.Pipe()
	errc := make(chan error, 1)
	go func() {
		_, err := src.PgConn().CopyTo(ctx, pw, "COPY ("+selectSQL+") TO STDOUT WITH (FORMAT csv)")
		pw.CloseWithError(err)
		errc <- err
	}()
	tag, err := dst.PgConn().CopyFrom(ctx, pr, copyFromSQL+" FROM STDIN WITH (FORMAT csv)")
	if err != nil {
		log.Fatalf("copy from: %v", err)
	}
	if err := <-errc; err != nil {
		log.Fatalf("copy to: %v", err)
	}
	return tag.RowsAffected()
}

func copyAll(ctx context.Context, srcDSN, dstDSN string, days int) {
	if srcDSN == "" {
		log.Fatal("SRC_DSN is not set")
	}
	src := connect(ctx, srcDSN, "src")
	defer src.Close(ctx)
	dst := connect(ctx, dstDSN, "dst")
	defer dst.Close(ctx)

	for _, t := range plainTables {
		cols := columns(ctx, src, t)
		if len(cols) == 0 {
			fmt.Printf("%-24s absent on source, skipped\n", t)
			continue
		}
		list := strings.Join(cols, ",")
		start := time.Now()
		// Whole-table tables are replaced atomically. DELETE rather than
		// TRUNCATE: tenants is referenced by geofences and TRUNCATE refuses
		// that even inside one transaction; the order above has referenced
		// tables first, so re-runs converge.
		tx, err := dst.Begin(ctx)
		if err != nil {
			log.Fatal(err)
		}
		if _, err := tx.Exec(ctx, "DELETE FROM "+pgx.Identifier{t}.Sanitize()); err != nil {
			log.Fatalf("clear %s: %v", t, err)
		}
		n := stream(ctx, src, tx.Conn(), fmt.Sprintf("SELECT %s FROM %s", list, t), fmt.Sprintf("COPY %s(%s)", t, list))
		if err := tx.Commit(ctx); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("%-24s %9d rows  %s\n", t, n, time.Since(start).Round(time.Second))
	}

	// Hypertables: one day per transaction, oldest first, bounded by `days`.
	today := time.Now().UTC().Truncate(24 * time.Hour)
	for _, t := range dayTables {
		cols := columns(ctx, src, t)
		list := strings.Join(cols, ",")
		for d := days - 1; d >= -1; d-- { // -1 = tomorrow, for fixes timestamped just ahead
			from := today.AddDate(0, 0, -d)
			to := from.AddDate(0, 0, 1)
			start := time.Now()
			// The schema only pre-creates yesterday..+3; older days need their
			// partition first. In its OWN transaction: CREATE TABLE ... PARTITION
			// OF takes ACCESS EXCLUSIVE on the parent, and holding that for the
			// length of a day's copy would stall ingest once it writes here.
			part := fmt.Sprintf("%s_%s", t, from.Format("20060102"))
			if _, err := dst.Exec(ctx, fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s PARTITION OF %s FOR VALUES FROM ('%s') TO ('%s')`,
				pgx.Identifier{part}.Sanitize(), pgx.Identifier{t}.Sanitize(), from.Format("2006-01-02"), to.Format("2006-01-02"))); err != nil {
				log.Fatalf("partition %s: %v", part, err)
			}
			tx, err := dst.Begin(ctx)
			if err != nil {
				log.Fatal(err)
			}
			if _, err := tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE "time" >= $1 AND "time" < $2`, t), from, to); err != nil {
				log.Fatalf("clear %s %s: %v", t, from.Format("2006-01-02"), err)
			}
			sel := fmt.Sprintf(`SELECT %s FROM %s WHERE "time" >= '%s' AND "time" < '%s'`, list, t, from.Format(time.RFC3339), to.Format(time.RFC3339))
			n := stream(ctx, src, tx.Conn(), sel, fmt.Sprintf("COPY %s(%s)", t, list))
			if err := tx.Commit(ctx); err != nil {
				log.Fatal(err)
			}
			fmt.Printf("%-16s %s %9d rows  %s\n", t, from.Format("2006-01-02"), n, time.Since(start).Round(time.Second))
		}
	}
}

// catchup is the post-cutover tool. `copy` replaces whole tables, which is
// right while RDS is idle and wrong the moment ingest writes there: it would
// clobber `latest` and every event the new tasks stored. This instead
// appends what Tiger received in the window and RDS lacks, matched on the
// natural key (never the id — both databases have been generating those
// independently since the roll). Aggregates (vehicle_day, coverage_*) are
// left alone: a few minutes' gap in a rollup is noise; a clobber is not.
func catchup(ctx context.Context, srcDSN, dstDSN string, from, to time.Time) {
	if srcDSN == "" {
		log.Fatal("SRC_DSN is not set")
	}
	src := connect(ctx, srcDSN, "src")
	defer src.Close(ctx)
	dst := connect(ctx, dstDSN, "dst")
	defer dst.Close(ctx)

	type spec struct {
		table, timeCol string
		cols           []string // empty = every column; set to omit generated ids
		notExists      string   // correlates tmp t with live x
	}
	specs := []spec{
		{"telemetry", "time", nil, `x.imei = t.imei AND x."time" = t."time"`},
		{"mobile_telemetry", "time", nil, `x.driver = t.driver AND x."time" = t."time"`},
		{"green_driving_events", "received_at", []string{"imei", "event_type", "value", "duration_ms", "occurred_at", "lat", "lon", "speed", "raw", "received_at"},
			`x.imei = t.imei AND x.occurred_at = t.occurred_at AND x.event_type = t.event_type`},
		{"dashcam_alarms", "received_at", []string{"device_id", "alarm_id", "code", "occurred_at", "lat", "lon", "speed", "raw", "received_at", "gforce"},
			`x.device_id = t.device_id AND x.occurred_at = t.occurred_at AND x.code = t.code`},
	}
	for _, sp := range specs {
		cols := sp.cols
		if cols == nil {
			cols = columns(ctx, src, sp.table)
		}
		list := strings.Join(cols, ",")
		start := time.Now()
		tx, err := dst.Begin(ctx)
		if err != nil {
			log.Fatal(err)
		}
		if _, err := tx.Exec(ctx, fmt.Sprintf(`CREATE TEMP TABLE t_catchup ON COMMIT DROP AS SELECT %s FROM %s WHERE false`, list, sp.table)); err != nil {
			log.Fatalf("%s temp: %v", sp.table, err)
		}
		sel := fmt.Sprintf(`SELECT %s FROM %s WHERE %q >= '%s' AND %q < '%s'`, list, sp.table, sp.timeCol, from.Format(time.RFC3339), sp.timeCol, to.Format(time.RFC3339))
		got := stream(ctx, src, tx.Conn(), sel, fmt.Sprintf("COPY t_catchup(%s)", list))
		tag, err := tx.Exec(ctx, fmt.Sprintf(`INSERT INTO %s(%s) SELECT %s FROM t_catchup t WHERE NOT EXISTS (SELECT 1 FROM %s x WHERE %s)`,
			sp.table, list, list, sp.table, sp.notExists))
		if err != nil {
			log.Fatalf("%s insert: %v", sp.table, err)
		}
		if err := tx.Commit(ctx); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("%-22s tiger had %8d in window, appended %8d  %s\n", sp.table, got, tag.RowsAffected(), time.Since(start).Round(time.Second))
	}
}

func verify(ctx context.Context, srcDSN, dstDSN string, days int) {
	src := connect(ctx, srcDSN, "src")
	defer src.Close(ctx)
	dst := connect(ctx, dstDSN, "dst")
	defer dst.Close(ctx)
	count := func(c *pgx.Conn, sql string) int64 {
		var n int64
		if err := c.QueryRow(ctx, sql).Scan(&n); err != nil {
			return -1
		}
		return n
	}
	bad := 0
	for _, t := range plainTables {
		a, b := count(src, "SELECT count(*) FROM "+t), count(dst, "SELECT count(*) FROM "+t)
		mark := "  "
		if a != b {
			mark = "!!"
			bad++
		}
		fmt.Printf("%s %-24s src %9d  dst %9d\n", mark, t, a, b)
	}
	since := time.Now().UTC().Truncate(24*time.Hour).AddDate(0, 0, -(days - 1))
	for _, t := range dayTables {
		q := fmt.Sprintf(`SELECT count(*) FROM %s WHERE "time" >= '%s'`, t, since.Format(time.RFC3339))
		a, b := count(src, q), count(dst, q)
		mark := "  "
		if a != b {
			mark = "!!"
			bad++
		}
		fmt.Printf("%s %-24s src %9d  dst %9d   (since %s)\n", mark, t, a, b, since.Format("2006-01-02"))
	}
	if bad > 0 {
		os.Exit(1)
	}
}

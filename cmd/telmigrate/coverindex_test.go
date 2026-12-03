package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

// Against a PostGIS database, in a schema of its own that it drops afterwards.
// Skips without one.
func TestCoverIndex(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set TEST_DATABASE_URL to run")
	}
	ctx := context.Background()
	c, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer c.Close(ctx)
	schema := fmt.Sprintf("coverindex_test_%d", os.Getpid())
	exec := func(sql string) {
		t.Helper()
		if _, err := c.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	exec(`CREATE EXTENSION IF NOT EXISTS postgis`)
	exec(`CREATE SCHEMA ` + schema)
	defer c.Exec(ctx, `DROP SCHEMA `+schema+` CASCADE`)
	exec(`SET search_path = ` + schema + `, public`)

	exec(`CREATE TABLE telemetry (time timestamptz NOT NULL, imei text NOT NULL, geom geography(Point,4326),
		bearing real, speed real, ignition boolean, jalan text) PARTITION BY RANGE ("time")`)
	exec(`CREATE INDEX idx_tel_imei ON telemetry (imei, "time" DESC)`)
	for _, d := range []string{"20261201", "20261202", "20261203"} {
		exec(fmt.Sprintf(`CREATE TABLE telemetry_%s PARTITION OF telemetry FOR VALUES FROM ('%s') TO ('%s'::date + 1)`, d, d, d))
	}
	exec(`INSERT INTO telemetry SELECT '2026-12-01'::timestamptz + n * interval '90 s', 'IMEI-' || (n % 7),
		ST_SetSRID(ST_MakePoint(106.8, -6.2), 4326)::geography, 90, n % 80, true, 'Jl. Test'
		FROM generate_series(0, 2 * 960 - 1) n`)
	// What a stopped run leaves: a finished but unattached index on one
	// partition, and an invalid one (a failed CONCURRENTLY build) on another.
	exec(`CREATE INDEX telemetry_20261201_imei_cover ON telemetry_20261201 ` + coverIndexDef)
	if _, err := c.Exec(ctx, `CREATE UNIQUE INDEX CONCURRENTLY telemetry_20261202_imei_cover ON telemetry_20261202 (imei)`); err == nil {
		t.Fatal("setup: expected the unique build to fail and leave an invalid index")
	}

	var out bytes.Buffer
	if err := coverIndex(ctx, c, &out); err != nil {
		t.Fatalf("coverIndex: %v\n%s", err, out.String())
	}
	if !strings.Contains(out.String(), "valid on 3 partitions (3 built now)") {
		t.Errorf("first run output:\n%s", out.String())
	}
	if left, _ := uncoveredPartitions(ctx, c); len(left) != 0 {
		t.Errorf("uncovered after first run: %v", left)
	}

	out.Reset()
	if err := coverIndex(ctx, c, &out); err != nil {
		t.Fatalf("second run: %v", err)
	}
	if !strings.Contains(out.String(), "(0 built now)") {
		t.Errorf("second run rebuilt something:\n%s", out.String())
	}

	// A partition created later (as partition_maintenance does) gets the
	// index from the parent.
	exec(`CREATE TABLE telemetry_20261204 PARTITION OF telemetry FOR VALUES FROM ('20261204') TO ('20261205')`)
	if left, _ := uncoveredPartitions(ctx, c); len(left) != 0 {
		t.Errorf("new partition not covered: %v", left)
	}

	// The lean history read is answered from the index alone.
	exec(`SET enable_seqscan = off`)
	exec(`SET enable_bitmapscan = off`)
	rows, err := c.Query(ctx, `EXPLAIN SELECT imei, time, ST_Y(geom::geometry) AS lat, ST_X(geom::geometry) AS lon,
		speed::float8, bearing::float8, ignition FROM telemetry
		WHERE imei = 'IMEI-3' AND time >= '2026-12-01' AND time <= '2026-12-02 12:00' ORDER BY time LIMIT 200000`)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	if p := strings.Join(plan, "\n"); strings.Count(p, "Index Only Scan") != 2 {
		t.Errorf("want an Index Only Scan on both partitions:\n%s", p)
	}
}

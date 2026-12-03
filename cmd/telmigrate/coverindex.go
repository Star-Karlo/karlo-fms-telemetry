package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// coverIndexDef must match idx_tel_imei_cover in db/rds/schema.sql: ATTACH
// refuses a partition index whose definition differs from the parent's.
const coverIndexDef = `(imei, "time" DESC) INCLUDE (geom, speed, bearing, ignition)`

// buildCoverIndex adds idx_tel_imei_cover to the live, partitioned telemetry
// table without blocking ingest.
func buildCoverIndex(ctx context.Context, dst string) {
	c := connect(ctx, dst, "dst")
	defer c.Close(ctx)
	if err := coverIndex(ctx, c, os.Stdout); err != nil {
		log.Fatalf("coverindex: %v", err)
	}
}

// coverIndex builds idx_tel_imei_cover one partition at a time and reports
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
	if _, err := c.Exec(ctx, `CREATE INDEX IF NOT EXISTS idx_tel_imei_cover ON ONLY telemetry `+coverIndexDef); err != nil {
		return fmt.Errorf("parent index: %w", err)
	}
	parts, err := uncoveredPartitions(ctx, c)
	if err != nil {
		return err
	}
	for _, p := range parts {
		tbl, idx := pgx.Identifier{p}.Sanitize(), pgx.Identifier{p + "_imei_cover"}.Sanitize()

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
		if _, err := c.Exec(ctx, `ALTER INDEX idx_tel_imei_cover ATTACH PARTITION `+idx); err != nil {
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
	if err := c.QueryRow(ctx, `SELECT indisvalid FROM pg_index WHERE indexrelid = 'idx_tel_imei_cover'::regclass`).Scan(&valid); err != nil {
		return err
	}
	if !valid {
		left, _ := uncoveredPartitions(ctx, c)
		return fmt.Errorf("idx_tel_imei_cover is still invalid; partitions without it: %s; run again", strings.Join(left, ", "))
	}
	fmt.Fprintf(out, "idx_tel_imei_cover: valid on %d partitions (%d built now)\n", countPartitions(ctx, c), len(parts))
	return nil
}

// uncoveredPartitions lists telemetry's partitions with no index attached to
// idx_tel_imei_cover, oldest first (the names end in YYYYMMDD).
func uncoveredPartitions(ctx context.Context, c *pgx.Conn) ([]string, error) {
	rows, err := c.Query(ctx, `
SELECT p.relname::text FROM pg_inherits i JOIN pg_class p ON p.oid = i.inhrelid
WHERE i.inhparent = 'telemetry'::regclass
  AND NOT EXISTS (
    SELECT 1 FROM pg_inherits ii JOIN pg_index x ON x.indexrelid = ii.inhrelid
    WHERE ii.inhparent = 'idx_tel_imei_cover'::regclass AND x.indrelid = p.oid)
ORDER BY p.relname`)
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

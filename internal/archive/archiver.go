// Package archive exports historical telemetry to Parquet for cold storage.
// One UTC day per run; the S3 upload is intentionally left as a stub for now.
package archive

import (
	"cmp"
	"context"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/parquet-go/parquet-go"
)

// Row is one telemetry record in the Parquet file: geom is flattened to
// lat/lon and metadata is kept as a JSON string. Pointer fields are nullable.
type Row struct {
	TimeMs     int64    `parquet:"time_ms"`     // dateGps, unix millis
	ReceivedMs *int64   `parquet:"received_ms"` // dateCreated, unix millis
	IMEI       string   `parquet:"imei"`
	Lat        *float64 `parquet:"lat"`
	Lon        *float64 `parquet:"lon"`
	Bearing    *float64 `parquet:"bearing"`
	Speed      *float64 `parquet:"speed"`
	Ignition   *bool    `parquet:"ignition"`
	Kecamatan  string   `parquet:"kecamatan"`
	Kelurahan  string   `parquet:"kelurahan"`
	Kabupaten  string   `parquet:"kabupaten"`
	Kota       string   `parquet:"kota"`
	Provinsi   string   `parquet:"provinsi"`
	Jalan      string   `parquet:"jalan"`
	Metadata   string   `parquet:"metadata"` // JSON
}

// ExportDay writes all telemetry for the UTC day of `day` to
// baseDir/telemetry/date=YYYY-MM-DD/part.parquet and returns the path + row count.
func ExportDay(ctx context.Context, pool *pgxpool.Pool, baseDir string, day time.Time) (string, int, error) {
	start := day.UTC().Truncate(24 * time.Hour)
	end := start.Add(24 * time.Hour)

	const q = `
SELECT (extract(epoch from time) * 1000)::bigint,
       (extract(epoch from received_at) * 1000)::bigint,
       imei,
       ST_Y(geom::geometry), ST_X(geom::geometry),
       bearing, speed, ignition,
       coalesce(kecamatan, ''), coalesce(kelurahan, ''), coalesce(kabupaten, ''),
       coalesce(kota, ''), coalesce(provinsi, ''), coalesce(jalan, ''),
       coalesce(metadata::text, '{}')
FROM telemetry
WHERE time >= $1 AND time < $2
ORDER BY time`

	dbRows, err := pool.Query(ctx, q, start, end)
	if err != nil {
		return "", 0, err
	}
	defer dbRows.Close()

	var rows []Row
	for dbRows.Next() {
		var r Row
		if err := dbRows.Scan(&r.TimeMs, &r.ReceivedMs, &r.IMEI, &r.Lat, &r.Lon,
			&r.Bearing, &r.Speed, &r.Ignition,
			&r.Kecamatan, &r.Kelurahan, &r.Kabupaten, &r.Kota, &r.Provinsi, &r.Jalan, &r.Metadata); err != nil {
			return "", 0, err
		}
		rows = append(rows, r)
	}
	if err := dbRows.Err(); err != nil {
		return "", 0, err
	}

	dir := filepath.Join(baseDir, "telemetry", "date="+start.Format("2006-01-02"))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", 0, err
	}
	path := filepath.Join(dir, "part.parquet")

	if err := WriteParquet(rows, path); err != nil {
		return "", 0, err
	}
	return path, len(rows), nil
}

// rowsPerGroup is how many rows one Parquet row group holds. A reader skips a
// whole group when its IMEI range cannot match, so this sets the least one
// truck's lookup reads. A truck logs about 850 rows a day; much smaller groups
// would compress worse and grow the footer every query reads first.
const rowsPerGroup = 20_000

// WriteParquet writes rows to a Parquet file at path (creating it). An empty
// slice still writes a valid, header-only file. Reused by the archiver, the
// rewrite and the legacy migrator.
//
// The layout is what keeps Athena cheap, since it bills by bytes scanned:
// rows are sorted by truck and then time, split into small row groups, and
// compressed. One truck's day then sits in one or two groups and the rest are
// skipped. Before this a day was one uncompressed group in time order,
// so every lookup read the whole fleet. rows is sorted in place.
func WriteParquet(rows []Row, path string) error {
	slices.SortStableFunc(rows, func(a, b Row) int {
		return cmp.Or(cmp.Compare(a.IMEI, b.IMEI), cmp.Compare(a.TimeMs, b.TimeMs))
	})

	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	w := parquet.NewGenericWriter[Row](f,
		parquet.Compression(&parquet.Zstd),
		parquet.MaxRowsPerRowGroup(rowsPerGroup),
	)
	if len(rows) > 0 {
		if _, err := w.Write(rows); err != nil {
			return err
		}
	}
	return w.Close()
}

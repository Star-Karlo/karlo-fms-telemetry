package archive

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/parquet-go/parquet-go"
)

func ptr[T any](v T) *T { return &v }

// day is a fleet's day in time order, the order the database hands it over.
func day(trucks, perTruck int) []Row {
	var rows []Row
	for i := range perTruck {
		for t := range trucks {
			r := Row{TimeMs: int64(i) * 90_000, IMEI: fmt.Sprintf("35%013d", (t*7919)%trucks),
				Lat: ptr(-6.2 + float64(i)/1e4), Lon: ptr(106.8), Ignition: ptr(i%2 == 0),
				Provinsi: "Jawa Barat", Metadata: fmt.Sprintf(`{"io":{"n":%d}}`, i)}
			if i%5 != 0 { // some fixes have no receive time or speed
				r.ReceivedMs, r.Speed = ptr(r.TimeMs+900), ptr(40.0)
			}
			rows = append(rows, r)
		}
	}
	return rows
}

func write(t *testing.T, rows []Row) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "part.parquet")
	if err := WriteParquet(rows, p); err != nil {
		t.Fatal(err)
	}
	return p
}

func open(t *testing.T, path string) *parquet.File {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	st, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	pf, err := parquet.OpenFile(f, st.Size())
	if err != nil {
		t.Fatal(err)
	}
	return pf
}

// Athena skips a row group only if the footer says which trucks it holds, so
// the layout is worth nothing without the split, the order and the statistics.
func TestOneTruckIsInFewRowGroups(t *testing.T) {
	const trucks, perTruck = 200, 500
	pf := open(t, write(t, day(trucks, perTruck)))

	groups := pf.Metadata().RowGroups
	if want := trucks * perTruck / rowsPerGroup; len(groups) != want {
		t.Fatalf("%d row groups, want %d", len(groups), want)
	}
	imei, hits, prev := "350000000000042", 0, ""
	for i, g := range groups {
		if g.NumRows > rowsPerGroup {
			t.Errorf("group %d holds %d rows, more than %d", i, g.NumRows, rowsPerGroup)
		}
		for _, c := range g.Columns {
			if c.MetaData.Codec.String() != "ZSTD" {
				t.Errorf("group %d column %v is %s, want ZSTD", i, c.MetaData.PathInSchema, c.MetaData.Codec)
			}
			if c.MetaData.PathInSchema[0] != "imei" {
				continue
			}
			lo, hi := string(c.MetaData.Statistics.MinValue), string(c.MetaData.Statistics.MaxValue)
			if lo == "" || hi == "" {
				t.Fatalf("group %d has no imei statistics", i)
			}
			if lo < prev {
				t.Errorf("group %d starts at %s, before the previous group's end %s", i, lo, prev)
			}
			prev = hi
			if lo <= imei && imei <= hi {
				hits++
			}
		}
	}
	if hits < 1 || hits > 2 {
		t.Errorf("one truck's rows need %d groups, want 1 or 2", hits)
	}
}

func TestWriteParquetSortsByTruckThenTime(t *testing.T) {
	var got []Row
	if err := readRows(write(t, day(7, 50)), func(rs []Row) { got = append(got, rs...) }); err != nil {
		t.Fatal(err)
	}
	if len(got) != 350 {
		t.Fatalf("read %d rows, want 350", len(got))
	}
	for i := 1; i < len(got); i++ {
		a, b := got[i-1], got[i]
		if a.IMEI > b.IMEI || a.IMEI == b.IMEI && a.TimeMs > b.TimeMs {
			t.Fatalf("row %d (%s %d) comes after (%s %d)", i, b.IMEI, b.TimeMs, a.IMEI, a.TimeMs)
		}
	}
}

func TestWriteParquetEmptyDay(t *testing.T) {
	if n := open(t, write(t, nil)).NumRows(); n != 0 {
		t.Fatalf("%d rows, want 0", n)
	}
}

// A day in the old layout, split over files as the migrated years are, comes
// out as one file with every row unchanged.
func TestRelayKeepsEveryRow(t *testing.T) {
	rows := day(40, 100)
	dir := t.TempDir()
	var in []string
	for i := 0; i < len(rows); i += 1500 {
		p := filepath.Join(dir, fmt.Sprintf("in-%d.parquet", i))
		if err := parquet.WriteFile(p, rows[i:min(i+1500, len(rows))]); err != nil {
			t.Fatal(err)
		}
		in = append(in, p)
	}
	var want, got digest
	for i := range rows {
		want.add(&rows[i])
	}
	out := filepath.Join(dir, "out.parquet")
	n, err := relay(in, out)
	if err != nil {
		t.Fatal(err)
	}
	if err := readRows(out, func(rs []Row) {
		for i := range rs {
			got.add(&rs[i])
		}
	}); err != nil {
		t.Fatal(err)
	}
	if n != len(rows) || got != want {
		t.Fatalf("relay kept %d rows (%+v), want %d (%+v)", n, got, len(rows), want)
	}
}

func TestDigestSeesAnyChange(t *testing.T) {
	base := day(1, 2)[1]
	sum := func(rs ...Row) digest {
		var d digest
		for i := range rs {
			d.add(&rs[i])
		}
		return d
	}
	other := day(1, 3)[2]
	if sum(base, other) != sum(other, base) {
		t.Error("the digest depends on row order")
	}
	for name, change := range map[string]func(*Row){
		"time": func(r *Row) { r.TimeMs++ }, "received null": func(r *Row) { r.ReceivedMs = nil },
		"imei": func(r *Row) { r.IMEI = "x" }, "lat": func(r *Row) { r.Lat = ptr(1.0) },
		"speed zero is not null": func(r *Row) { r.Speed = nil }, "ignition": func(r *Row) { r.Ignition = nil },
		"text moved between columns": func(r *Row) { r.Kota, r.Provinsi = r.Provinsi, "" },
		"metadata":                   func(r *Row) { r.Metadata = "{}" },
	} {
		c := base
		change(&c)
		if sum(c) == sum(base) {
			t.Errorf("%s: the change went unseen", name)
		}
	}
	if sum(base, base) == sum(base) {
		t.Error("a repeated row went unseen")
	}
}

package ingest

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func canRow(imei, at string, rpm, speed, level float64) Row {
	t, err := time.Parse(time.RFC3339, at)
	if err != nil {
		panic(err)
	}
	return Row{Reading: Reading{
		IMEI: imei, GPSTime: t, ReceivedAt: t, Lat: -7.18, Lon: 112.61, Speed: speed,
		Metadata: map[string]any{canRPMKey: rpm, canFuelKey: level, "satellites": 17.0, "_raw": "sent"},
	}}
}

// K-9467-BF, 14 December 2026: parked with the engine off, the gauge read 61
// on a full tank, then climbed back over the first minutes of driving.
func TestCANFuelIsNullUntilTheGaugeCanBeBelieved(t *testing.T) {
	const k = "354002392595920"
	rows := []Row{
		canRow(k, "2026-12-14T06:20:00Z", 1200, 40, 100), // running, start unknown: waits
		canRow(k, "2026-12-14T06:21:30Z", 1200, 40, 100),
		canRow(k, "2026-12-14T06:23:00Z", 1200, 40, 100), // three minutes in
		canRow(k, "2026-12-14T06:31:00Z", 91, 0, 100),    // stopped; last frame repeated
		canRow(k, "2026-12-14T06:40:00Z", 0, 0, 55),      // resting value
		canRow(k, "2026-12-14T06:51:00Z", 750, 0, 61),    // started
		canRow(k, "2026-12-14T06:52:30Z", 853, 30, 81),
		canRow(k, "2026-12-14T06:54:00Z", 372, 15, 99), // labouring in gear is running
	}
	want := []string{"engine_starting", "engine_starting", "", "engine_off", "engine_off", "engine_starting", "engine_starting", ""}

	got, after := judgeBatch(rows, map[string]engineState{}, true)
	for i := range rows {
		lvl, has := got[i][canFuelKey]
		why, _ := got[i][metaFuelNull].(string)
		if !has {
			t.Errorf("row %d: the level must stay present, as null", i)
		}
		if why != want[i] || (lvl == nil) != (want[i] != "") {
			t.Errorf("row %d: level %v why %q, want why %q", i, lvl, why, want[i])
		}
		if got[i][canRPMKey] == nil || got[i]["satellites"] != 17.0 || got[i]["_raw"] != "sent" {
			t.Errorf("row %d: another field changed: %v", i, got[i])
		}
		if rows[i].Reading.Metadata[canFuelKey] == nil {
			t.Errorf("row %d: the reading itself was changed", i)
		}
	}
	if s := after[7].since; s.Format("15:04:05") != "06:51:00" {
		t.Errorf("engine start = %v, want 06:51:00", s)
	}
}

func TestCANFuelStateAcrossBatches(t *testing.T) {
	at := func(s string) time.Time { v, _ := time.Parse(time.RFC3339, s); return v }
	running := engineState{at: at("2026-12-14T07:00:00Z"), since: at("2026-12-14T06:00:00Z")}
	cases := []struct {
		name  string
		row   Row
		st    engineState
		known bool
		why   string
	}{
		{"still running", canRow("a", "2026-12-14T07:01:30Z", 600, 0, 80), running, true, ""},
		{"silent too long to know", canRow("a", "2026-12-14T07:30:00Z", 600, 0, 55), running, true, "engine_starting"},
		{"late fix, engine running", canRow("a", "2026-12-14T06:50:00Z", 600, 0, 80), running, true, ""},
		{"late fix, engine off", canRow("a", "2026-12-14T06:50:00Z", 0, 0, 55), running, true, "engine_off"},
		{"state unreadable, engine running", canRow("a", "2026-12-14T07:01:30Z", 600, 0, 80), engineState{}, false, ""},
		{"state unreadable, engine off", canRow("a", "2026-12-14T07:01:30Z", 0, 0, 55), engineState{}, false, "engine_off"},
	}
	for _, c := range cases {
		md, _ := judgeCANFuel(c.row.Reading, c.st, c.known)
		if why, _ := md[metaFuelNull].(string); why != c.why {
			t.Errorf("%s: %q, want %q", c.name, why, c.why)
		}
	}
	if _, after := judgeCANFuel(cases[3].row.Reading, running, true); after != running {
		t.Error("a late fix must not move the engine state")
	}
}

// A tracker with its own fuel sensor, or a CAN level with no engine speed
// beside it, gives nothing to judge by and is stored as sent.
func TestOtherFuelReadingsAreLeftAlone(t *testing.T) {
	now := time.Now()
	rows := []Row{
		{Reading: Reading{IMEI: "lls", GPSTime: now, Metadata: map[string]any{"Fuel Level": 40.0}}},
		{Reading: Reading{IMEI: "norpm", GPSTime: now, Metadata: map[string]any{canFuelKey: 40.0}}},
		{Reading: Reading{IMEI: "none", GPSTime: now, Metadata: nil}},
	}
	got, _ := judgeBatch(rows, map[string]engineState{}, true)
	if got[0]["Fuel Level"] != 40.0 || got[1][canFuelKey] != 40.0 || got[2] != nil {
		t.Errorf("changed: %v", got)
	}
}

// Through the database: history holds the null, the current-state row keeps
// the last usable level, and the engine start survives between batches.
func TestCANFuelStored(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set TEST_DATABASE_URL to run")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	const imei = "test-canfuel"
	clean := func() {
		_, _ = pool.Exec(ctx, `DELETE FROM telemetry WHERE imei=$1`, imei)
		_, _ = pool.Exec(ctx, `DELETE FROM latest WHERE imei=$1`, imei)
	}
	clean()
	defer clean()

	w := NewWriter(pool)
	base := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	at := func(m float64) string {
		return base.Add(time.Duration(m * float64(time.Minute))).Format(time.RFC3339)
	}
	for _, r := range []Row{ // one batch each, as trackers send
		canRow(imei, at(0), 600, 0, 96), canRow(imei, at(1.5), 1200, 40, 97),
		canRow(imei, at(3), 1200, 40, 98), canRow(imei, at(6), 0, 0, 55),
	} {
		if err := w.WriteBatch(ctx, []Row{r}); err != nil {
			t.Fatal(err)
		}
	}

	rows, err := pool.Query(ctx, `SELECT metadata, ST_Y(geom::geometry) FROM telemetry WHERE imei=$1 ORDER BY time`, imei)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	want := []any{nil, nil, 98.0, nil}
	n := 0
	for rows.Next() {
		var raw []byte
		var lat float64
		if err := rows.Scan(&raw, &lat); err != nil {
			t.Fatal(err)
		}
		var md map[string]any
		_ = json.Unmarshal(raw, &md)
		if lvl, has := md[canFuelKey]; !has || lvl != want[n] || lat > -7 {
			t.Errorf("history row %d: level %v (present %v) lat %v, want level %v", n, lvl, has, lat, want[n])
		}
		if _, has := md[metaEngineSince]; has {
			t.Errorf("history row %d carries %s", n, metaEngineSince)
		}
		n++
	}
	if n != 4 {
		t.Fatalf("stored %d history rows, want 4", n)
	}

	var raw []byte
	if err := pool.QueryRow(ctx, `SELECT metadata FROM latest WHERE imei=$1`, imei).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var md map[string]any
	_ = json.Unmarshal(raw, &md)
	if md[canFuelKey] != 98.0 || md["_fuel_at"] != at(3) || md[metaFuelNull] != fuelEngineOff {
		t.Errorf("current state: level %v at %v, reason %v", md[canFuelKey], md["_fuel_at"], md[metaFuelNull])
	}
}

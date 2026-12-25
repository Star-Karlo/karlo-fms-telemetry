package ingest

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Skips without a DB.
func TestStateSinceAfterSilence(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set TEST_DATABASE_URL to run")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer pool.Close()

	const imei = "test-state-since"
	start := time.Now().UTC().Truncate(time.Second).Add(-10 * time.Hour)
	on, off := true, false
	type fix struct {
		at       time.Duration
		speed    float64
		ignition *bool
	}
	for _, tc := range []struct {
		name  string
		fixes []fix
		want  time.Duration
	}{
		{"moving, steady", []fix{{0, 60, &on}, {5 * time.Minute, 60, &on}, {15 * time.Minute, 60, &on}}, 0},
		{"moving, silent for 6 hours", []fix{{0, 60, &on}, {6 * time.Hour, 60, &on}, {6*time.Hour + time.Minute, 60, &on}}, 6 * time.Hour},
		{"idle, silent for 6 hours", []fix{{0, 0, &on}, {6 * time.Hour, 0, &on}}, 6 * time.Hour},
		{"parked, silent for 9 hours", []fix{{0, 0, &off}, {9 * time.Hour, 0, &off}}, 0},
		{"parked, ignition not sent", []fix{{0, 0, nil}, {9 * time.Hour, 0, nil}}, 0},
		{"parked, then driving", []fix{{0, 0, &off}, {5 * time.Minute, 60, &on}}, 5 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clean := func() {
				for _, table := range []string{"telemetry", "latest"} {
					if _, err := pool.Exec(ctx, `DELETE FROM `+table+` WHERE imei = $1`, imei); err != nil {
						t.Fatal(err)
					}
				}
			}
			clean()
			t.Cleanup(clean)
			for _, f := range tc.fixes {
				at := start.Add(f.at)
				if err := NewWriter(pool).WriteBatch(ctx, []Row{{Reading: Reading{
					IMEI: imei, GPSTime: at, ReceivedAt: at, Lat: -7, Lon: 110, Speed: f.speed, Ignition: f.ignition,
				}}}); err != nil {
					t.Fatal(err)
				}
			}
			var got time.Time
			if err := pool.QueryRow(ctx, `SELECT (metadata->>'_state_since')::timestamptz FROM latest WHERE imei = $1`, imei).Scan(&got); err != nil {
				t.Fatal(err)
			}
			if !got.Equal(start.Add(tc.want)) {
				t.Errorf("state since %v after the start, want %v", got.Sub(start), tc.want)
			}
		})
	}
}

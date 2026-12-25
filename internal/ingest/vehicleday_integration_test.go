package ingest

import (
	"context"
	"errors"
	"math"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Skips without a DB. Uses today and tomorrow: a new database has partitions for them.
func TestRollupDistance(t *testing.T) {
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

	wib := time.FixedZone("WIB", 7*3600)
	now := time.Now().In(wib)
	day2 := time.Date(now.Year(), now.Month(), now.Day()+1, 0, 0, 0, 0, wib)
	day1 := day2.AddDate(0, 0, -1)
	const imei = "test-vehicle-day"
	svc := NewVehicleDay(pool)

	clean := func() {
		for _, table := range []string{"telemetry", "vehicle_day"} {
			if _, err := pool.Exec(ctx, `DELETE FROM `+table+` WHERE imei LIKE $1 || '%'`, imei); err != nil {
				t.Fatal(err)
			}
		}
	}
	add := func(t *testing.T, device string, at time.Time, km float64) {
		t.Helper()
		if _, err := pool.Exec(ctx, `INSERT INTO telemetry (time, imei, geom, speed, ignition)
			VALUES ($1, $2, ST_SetSRID(ST_MakePoint(110, $3), 4326)::geography, 60, true)`,
			at, device, -7+km*kmNorth); err != nil {
			t.Fatal(err)
		}
	}
	drive := func(t *testing.T, from time.Time, startKm float64, steps int) {
		for i := range steps {
			add(t, imei, from.Add(time.Duration(i)*5*time.Minute), startKm+float64(i)*5)
		}
	}
	roll := func(t *testing.T, days ...time.Time) {
		t.Helper()
		for _, d := range days {
			if err := svc.rollupDay(ctx, d, true); err != nil {
				t.Fatal(err)
			}
		}
	}
	want := func(t *testing.T, day time.Time, want float64) {
		t.Helper()
		var got float64
		if err := pool.QueryRow(ctx, `SELECT distance_km::float8 FROM vehicle_day WHERE imei = $1 AND day = $2::date`,
			imei, day.Format("2006-01-02")).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if math.Abs(got-want) > 0.01 {
			t.Errorf("%s: got %.3f km, want %.3f", day.Format("2006-01-02"), got, want)
		}
	}

	for name, run := range map[string]func(t *testing.T){
		"a point every 5 minutes": func(t *testing.T) {
			drive(t, day2.Add(8*time.Hour), 0, 13)
			roll(t, day2)
			want(t, day2, 60)
		},
		"a jump away, back after two hours": func(t *testing.T) {
			drive(t, day2.Add(8*time.Hour), 0, 3)
			add(t, imei, day2.Add(8*time.Hour+11*time.Minute), 200)
			drive(t, day2.Add(10*time.Hour), 12, 2)
			roll(t, day2)
			want(t, day2, 17)
		},
		"two points at the same second": func(t *testing.T) {
			drive(t, day2.Add(8*time.Hour), 0, 3)
			add(t, imei, day2.Add(8*time.Hour+5*time.Minute), 5)
			roll(t, day2)
			want(t, day2, 10)
		},
		"the step over midnight counts once, in the second day": func(t *testing.T) {
			drive(t, day2.Add(-8*time.Minute), 0, 4)
			roll(t, day1, day2)
			want(t, day1, 5)
			want(t, day2, 10)
		},
		"a jump just before midnight": func(t *testing.T) {
			drive(t, day2.Add(-8*time.Minute), 0, 4)
			add(t, imei, day2.Add(-time.Minute), 200)
			roll(t, day1, day2)
			want(t, day1, 5)
			want(t, day2, 10)
		},
		"26 hours without GPS": func(t *testing.T) {
			add(t, imei, day1.Add(8*time.Hour), 0)
			add(t, imei, day1.Add(34*time.Hour), 5.8)
			roll(t, day1, day2)
			want(t, day1, 0)
			want(t, day2, 5.8)
		},
		"stands still for a day": func(t *testing.T) {
			for h := range 24 {
				add(t, imei, day2.Add(time.Duration(h)*time.Hour), 0)
			}
			roll(t, day2)
			want(t, day2, 0)
		},
		"late points replace the total": func(t *testing.T) {
			add(t, imei, day2.Add(8*time.Hour), 0)
			roll(t, day2)
			want(t, day2, 0)
			drive(t, day2.Add(8*time.Hour+5*time.Minute), 5, 3)
			roll(t, day2)
			want(t, day2, 15)
			roll(t, day2)
			want(t, day2, 15)
		},
		"a point without a position": func(t *testing.T) {
			drive(t, day2.Add(8*time.Hour), 0, 3)
			if _, err := pool.Exec(ctx, `INSERT INTO telemetry (time, imei, speed) VALUES ($1, $2, 0)`,
				day2.Add(8*time.Hour+7*time.Minute), imei); err != nil {
				t.Fatal(err)
			}
			roll(t, day2)
			want(t, day2, 10)
		},
		"another truck next to it": func(t *testing.T) {
			drive(t, day2.Add(8*time.Hour), 0, 3)
			add(t, imei+"-2", day2.Add(8*time.Hour+time.Minute), 300)
			roll(t, day2)
			want(t, day2, 10)
		},
		"no points": func(t *testing.T) {
			drive(t, day1.Add(8*time.Hour), 0, 3)
			roll(t, day2)
			err := pool.QueryRow(ctx, `SELECT imei FROM vehicle_day WHERE imei = $1`, imei).Scan(new(string))
			if !errors.Is(err, pgx.ErrNoRows) {
				t.Errorf("a day without points got a row: %v", err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			clean()
			t.Cleanup(clean)
			run(t)
		})
	}
}

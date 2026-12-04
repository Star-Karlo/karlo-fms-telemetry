package dashcam

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/karlo/fms/internal/vss"
)

// The push feed and the evidence poller report the same alarm. Whichever
// arrives first, the table must end with ONE row, its id unchanged (so FMS's
// since-id poll does not alert twice), and the poller's evidence files in raw.
// Skips without a DB that has migrations 0024 and 0025 applied.
func TestPushAndPollerShareOneRow(t *testing.T) {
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

	push := NewAlarmPushRunner(nil, pool)
	poll := &EvidenceRunner{pool: pool}
	lat, lon, g := -6.2, 106.8, 0.62
	occurred := time.Date(2026, 11, 26, 10, 0, 0, 0, wib)

	pushed := func(id string) vss.Alarm {
		return vss.Alarm{DeviceID: "TEST-CAM", AlarmID: id, Code: 25, OccurredAt: occurred,
			Lat: &lat, Lon: &lon, Gforce: &g, Raw: `{"action":"80004"}`}
	}
	polled := func(id string) vss.AlarmEvidence {
		return vss.AlarmEvidence{DeviceID: "TEST-CAM", AlarmGuid: id, AlarmType: 25,
			AlarmTime: "2026-11-26 10:00:00", Lat: &lat, Lon: &lon,
			Files: []vss.EvidenceFile{{Channel: 1}}}
	}

	cases := []struct {
		name  string
		id    string
		order func(id string)
	}{
		{"push then poll", "test-push-first", func(id string) { push.store(ctx, pushed(id)); poll.store(ctx, polled(id)) }},
		{"poll then push", "test-poll-first", func(id string) { poll.store(ctx, polled(id)); push.store(ctx, pushed(id)) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _ = pool.Exec(ctx, `DELETE FROM dashcam_alarms WHERE alarm_id = $1`, tc.id)
			t.Cleanup(func() { _, _ = pool.Exec(ctx, `DELETE FROM dashcam_alarms WHERE alarm_id = $1`, tc.id) })

			tc.order(tc.id)
			var firstID int64
			if err := pool.QueryRow(ctx, `SELECT id FROM dashcam_alarms WHERE alarm_id = $1`, tc.id).Scan(&firstID); err != nil {
				t.Fatalf("no row: %v", err)
			}
			// A repeat push (the vendor re-sends start/ongoing/end) changes nothing.
			push.store(ctx, pushed(tc.id))

			var n int
			var id int64
			var raw json.RawMessage
			var at time.Time
			err := pool.QueryRow(ctx,
				`SELECT count(*) OVER (), id, raw, occurred_at FROM dashcam_alarms WHERE alarm_id = $1`, tc.id).
				Scan(&n, &id, &raw, &at)
			if err != nil {
				t.Fatal(err)
			}
			if n != 1 {
				t.Fatalf("%d rows for one alarm; want 1", n)
			}
			if id != firstID {
				t.Errorf("row id changed %d -> %d; FMS would see it as a new alarm", firstID, id)
			}
			var body struct {
				Files []vss.EvidenceFile `json:"files"`
			}
			if err := json.Unmarshal(raw, &body); err != nil || len(body.Files) != 1 {
				t.Errorf("raw lost the evidence files: %s", raw)
			}
			if !at.Equal(occurred) {
				t.Errorf("occurred_at %v; want %v", at, occurred)
			}
		})
	}
}

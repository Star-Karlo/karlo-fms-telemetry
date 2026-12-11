package dashcam

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/karlo/fms/internal/vss"
)

// EvidenceRunner polls VSS for recent alarm evidence per device and persists
// each event into dashcam_alarms — the reliable, HTTP-polled alternative to the
// push WebSocket (which the vendor server rejects at the handshake here). FMS
// reads the same table via /v1/dashcams/alarms, so alerts, notifications and
// webhooks flow unchanged; the difference is each alarm now also carries its
// evidence clip + snapshot download URLs.
//
// The same device list also carries each camera's OBD snapshot, so this runner
// hands it to the OBDStore on every sweep — vehicle data at no extra VSS cost.
type EvidenceRunner struct {
	vss    *vss.Client
	pool   *pgxpool.Pool
	obd    *OBDStore
	every  time.Duration
	window time.Duration
}

func NewEvidenceRunner(client *vss.Client, pool *pgxpool.Pool) *EvidenceRunner {
	return &EvidenceRunner{
		vss:   client,
		pool:  pool,
		obd:   NewOBDStore(pool),
		every: 90 * time.Second,
		// Wide look-back: catches infrequent events and absorbs any timezone skew
		// between our query window and the server's clock. Dedup on alarmGuid
		// makes the repeated overlap idempotent.
		window: 24 * time.Hour,
	}
}

// wib is the fleet's timezone. VSS reports and expects device-local times, and
// the devices run WIB (UTC+7); a FixedZone avoids depending on tzdata being in
// the container image.
var wib = time.FixedZone("WIB", 7*3600)

func (r *EvidenceRunner) Run(ctx context.Context) {
	if !r.vss.Enabled() {
		return
	}
	// First sweep shortly after start, then on the ticker.
	r.tick(ctx)
	t := time.NewTicker(r.every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			r.tick(ctx)
		}
	}
}

func (r *EvidenceRunner) tick(ctx context.Context) {
	devices, err := r.vss.ListDevices(ctx, "")
	if err != nil {
		log.Printf("evidence poller: list devices: %v", err)
		return
	}
	r.obd.Store(ctx, devices)
	from, to := evidenceWindow(time.Now(), r.window)
	for _, d := range devices {
		evs, err := r.vss.SearchAlarmEvidence(ctx, d.DeviceNo, from, to, "")
		if err != nil {
			log.Printf("evidence poller: %s: %v", d.DeviceNo, err)
			continue
		}
		for _, e := range evs {
			r.store(ctx, e)
		}
	}
}

// evidenceWindow is the range one sweep asks VSS for: the look-back, plus a
// small forward buffer for clock skew that stops at the end of today (WIB).
// VSS refuses a range spanning three calendar dates (status 10078, "Exceed
// query time range"); without the stop, every sweep from 22:00 to 24:00 WIB
// failed for every camera and that slot's alarms arrived after midnight.
func evidenceWindow(now time.Time, back time.Duration) (from, to time.Time) {
	now = now.In(wib)
	y, m, d := now.Date()
	endOfDay := time.Date(y, m, d, 23, 59, 59, 0, wib)
	to = now.Add(2 * time.Hour)
	if to.After(endOfDay) {
		to = endOfDay
	}
	return now.Add(-back), to
}

// store upserts one alarm (dedup on alarmGuid). The evidence files — clip and
// snapshot download URLs — are kept in raw so FMS can surface and download them.
// raw is refreshed when it changes: a camera can upload an event's clip after
// the event was first seen. The id stays, so FMS's alarm poll doesn't re-alert.
func (r *EvidenceRunner) store(ctx context.Context, e vss.AlarmEvidence) {
	if e.AlarmGuid == "" {
		return
	}
	occurred := time.Now()
	if t, err := time.ParseInLocation("2006-01-02 15:04:05", e.AlarmTime, wib); err == nil {
		occurred = t
	}
	raw, _ := json.Marshal(map[string]any{"alarm_type": e.AlarmType, "files": e.Files})
	c, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, err := r.pool.Exec(c, `
INSERT INTO dashcam_alarms (device_id, alarm_id, code, occurred_at, lat, lon, raw)
VALUES ($1, NULLIF($2,''), $3, $4, $5, $6, $7)
ON CONFLICT (alarm_id) WHERE alarm_id IS NOT NULL DO UPDATE SET raw = EXCLUDED.raw
  WHERE dashcam_alarms.raw IS DISTINCT FROM EXCLUDED.raw`,
		e.DeviceID, e.AlarmGuid, e.AlarmType, occurred, e.Lat, e.Lon, json.RawMessage(raw))
	if err != nil {
		log.Printf("evidence poller: store %s/%s: %v", e.DeviceID, e.AlarmGuid, err)
	}
}

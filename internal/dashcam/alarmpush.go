package dashcam

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/karlo/fms/internal/vss"
)

// AlarmPushRunner holds the VSS push WebSocket and writes each alarm into
// dashcam_alarms the moment it fires, instead of waiting for the evidence
// poller's next sweep (up to 90 s plus the per-device walk).
//
// It runs BESIDE the EvidenceRunner, never instead of it. The poller stays the
// safety net (a dropped socket loses pushes; the poller's 24 h look-back
// catches them) and the only source of the clip/snapshot files, which a push
// does not carry. Both write the same row: the unique index on alarm_id makes
// whichever arrives second a no-op here, and the poller's upsert then fills in
// raw with the files.
//
// That only holds if the push's alarmID IS the evidence's alarmGuid for the
// same event. Gtrack's server rejects the WebSocket handshake, so this was
// never seen on real data. Keep VSS_ALARM_PUSH off until one real event has
// been compared on the new server — if the ids differ, every alarm lands twice
// and FMS alerts twice.
type AlarmPushRunner struct {
	vss  *vss.Client
	pool *pgxpool.Pool
}

// NewAlarmPushRunner builds the runner.
func NewAlarmPushRunner(client *vss.Client, pool *pgxpool.Pool) *AlarmPushRunner {
	return &AlarmPushRunner{vss: client, pool: pool}
}

// Run keeps the subscription up until ctx ends, reconnecting with capped
// backoff. A no-op when VSS is not configured. Reconnection lives here, not in
// the client, so the backoff and the "why did the feed stop" logging sit in
// one place.
func (r *AlarmPushRunner) Run(ctx context.Context) {
	if !r.vss.Enabled() {
		return
	}
	const minBackoff, maxBackoff = 2 * time.Second, 2 * time.Minute
	backoff := minBackoff
	for ctx.Err() == nil {
		started := time.Now()
		err := r.vss.SubscribeAlarms(ctx, func(a vss.Alarm) { r.store(ctx, a) })
		if ctx.Err() != nil {
			return
		}
		// A socket that held for a while was healthy; start the backoff over so
		// one drop after hours does not wait two minutes to reconnect.
		if time.Since(started) > maxBackoff {
			backoff = minBackoff
		}
		log.Printf("dashcam alarm push: subscription ended (%v); reconnecting in %s", err, backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff *= 2; backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

// store writes one pushed alarm. DO NOTHING on a repeat: the vendor re-pushes
// an event (start/ongoing/end), and a row the poller already wrote carries the
// evidence files, which this payload does not have.
func (r *AlarmPushRunner) store(ctx context.Context, a vss.Alarm) {
	c, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, err := r.pool.Exec(c, `
INSERT INTO dashcam_alarms (device_id, alarm_id, code, occurred_at, lat, lon, speed, gforce, raw)
VALUES ($1, NULLIF($2,''), $3, $4, $5, $6, $7, $8, $9)
ON CONFLICT (alarm_id) WHERE alarm_id IS NOT NULL DO NOTHING`,
		a.DeviceID, a.AlarmID, a.Code, a.OccurredAt, a.Lat, a.Lon, a.Speed, a.Gforce, json.RawMessage(a.Raw))
	if err != nil {
		log.Printf("dashcam alarm push: store %s/%s: %v", a.DeviceID, a.AlarmID, err)
	}
}

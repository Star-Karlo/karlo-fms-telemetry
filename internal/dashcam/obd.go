package dashcam

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/karlo/fms/internal/vss"
)

// OBDStore keeps the cameras' vehicle-data snapshots (vss.OBDReading) in
// dashcam_obd. Fed by the evidence poller from the device list it already
// fetches, so capturing OBD costs no extra VSS call.
type OBDStore struct {
	pool *pgxpool.Pool
	// offUntil (unix seconds) pauses the store when the table does not exist
	// yet: one log line, then a retry every obdRetryAfter, instead of an error
	// every 90 s. A retry rather than "off until restart" because the table is
	// created by telmigrate from the SAME image the deploy rolls out, so the new
	// ingest is always running before the table can exist.
	offUntil atomic.Int64
}

// obdRetryAfter is how long the store waits before trying a missing table again.
const obdRetryAfter = 10 * time.Minute

// NewOBDStore builds the store.
func NewOBDStore(pool *pgxpool.Pool) *OBDStore { return &OBDStore{pool: pool} }

// Store writes the OBD snapshot of every device that has one. A snapshot the
// table already holds (same camera, same report time — the camera has not
// reported since the last poll) is skipped by the primary key.
func (s *OBDStore) Store(ctx context.Context, devices []vss.Device) {
	if s == nil || s.pool == nil || time.Now().Unix() < s.offUntil.Load() {
		return
	}
	b := &pgx.Batch{}
	for _, d := range devices {
		r, ok := d.OBD()
		if !ok {
			continue
		}
		b.Queue(`
INSERT INTO dashcam_obd (device_id, reported_at, engine_on, rpm, speed_kmh, coolant_c,
  fuel_rate, instant_fuel, supply_volts, mileage_total, lat, lon, raw)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
ON CONFLICT (device_id, reported_at) DO NOTHING`,
			r.DeviceID, r.ReportedAt, r.EngineOn, r.RPM, r.SpeedKmh, r.CoolantC,
			r.FuelRate, r.InstantFuel, r.SupplyVolts, r.MileageTotal, r.Lat, r.Lon, r.Raw)
	}
	if b.Len() == 0 {
		return
	}
	c, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := s.pool.SendBatch(c, b).Close(); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "42P01" { // undefined_table
			s.offUntil.Store(time.Now().Add(obdRetryAfter).Unix())
			log.Printf("dashcam obd: table dashcam_obd missing — OBD capture paused, retrying in %s (run: telmigrate dashcamobd)", obdRetryAfter)
			return
		}
		log.Printf("dashcam obd: store %d readings: %v", b.Len(), err)
	}
}

// OBDDTO is one stored snapshot as the endpoint returns it.
type OBDDTO struct {
	DeviceID     string   `json:"device_id"`
	ReportedAt   string   `json:"reported_at"`
	EngineOn     *bool    `json:"engine_on"`
	RPM          *float64 `json:"rpm"`
	SpeedKmh     *float64 `json:"speed_kmh"`
	CoolantC     *float64 `json:"coolant_c"`
	FuelRate     *float64 `json:"fuel_rate"`
	InstantFuel  *float64 `json:"instant_fuel"`
	SupplyVolts  *float64 `json:"supply_volts"`
	MileageTotal *float64 `json:"mileage_total"`
	Lat          *float64 `json:"lat"`
	Lon          *float64 `json:"lon"`
	// Raw is the camera's full status report, only with raw=1.
	Raw json.RawMessage `json:"raw,omitempty" swaggertype:"object"`
}

// obd godoc
//
//	@Summary		A camera's OBD (vehicle data) snapshots
//	@Description	The truck's engine values as the camera reported them — engine on, RPM, speed, coolant temperature, fuel rate — plus supply voltage, odometer and position at the same report. One snapshot per camera per poll (about 90 s) while the camera is reporting; newest first. limit=1 gives the latest. Fields the truck's ECU does not send read 0. fuel_rate, instant_fuel and mileage_total are stored in the device's units, which are not yet confirmed. Tenant-agnostic; FMS maps the camera to a vehicle.
//	@Tags			dashcams
//	@Produce		json
//	@Param			deviceId	path	string	true	"VSS device id"
//	@Param			from		query	string	false	"snapshots at or after this time (RFC3339); default 24 h before to"
//	@Param			to			query	string	false	"snapshots before this time (RFC3339); default now"
//	@Param			limit		query	int		false	"max rows (default 1000, max 5000)"
//	@Param			raw			query	string	false	"1 to include the camera's full status report"
//	@Success		200	{array}		dashcam.OBDDTO
//	@Failure		400	{object}	map[string]string
//	@Failure		503	{object}	map[string]string
//	@Security	IngestKey
//	@Security	ServiceToken
//	@Router			/v1/dashcams/{deviceId}/obd [get]
func (h *Handler) obd(w http.ResponseWriter, r *http.Request) {
	if h.pool == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "no database"})
		return
	}
	q := r.URL.Query()
	to := time.Now()
	if v := q.Get("to"); v != "" {
		t, err := time.Parse(time.RFC3339, v)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "to must be RFC3339"})
			return
		}
		to = t
	}
	from := to.Add(-24 * time.Hour)
	if v := q.Get("from"); v != "" {
		t, err := time.Parse(time.RFC3339, v)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "from must be RFC3339"})
			return
		}
		from = t
	}
	limit := 1000
	if v, err := strconv.Atoi(q.Get("limit")); err == nil && v > 0 && v <= 5000 {
		limit = v
	}
	withRaw := q.Get("raw") == "1"

	rows, err := h.pool.Query(r.Context(), `
SELECT device_id, reported_at, engine_on, rpm, speed_kmh, coolant_c, fuel_rate,
       instant_fuel, supply_volts, mileage_total, lat, lon,
       CASE WHEN $5 THEN raw END
FROM dashcam_obd
WHERE device_id = $1 AND reported_at >= $2 AND reported_at < $3
ORDER BY reported_at DESC
LIMIT $4`, chi.URLParam(r, "deviceId"), from, to, limit, withRaw)
	if err != nil {
		log.Printf("dashcam obd: query: %v", err)
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "obd store unavailable"})
		return
	}
	defer rows.Close()
	out := []OBDDTO{}
	for rows.Next() {
		var d OBDDTO
		var at time.Time
		if err := rows.Scan(&d.DeviceID, &at, &d.EngineOn, &d.RPM, &d.SpeedKmh, &d.CoolantC,
			&d.FuelRate, &d.InstantFuel, &d.SupplyVolts, &d.MileageTotal, &d.Lat, &d.Lon, &d.Raw); err != nil {
			log.Printf("dashcam obd: scan: %v", err)
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "obd store unavailable"})
			return
		}
		d.ReportedAt = at.UTC().Format(time.RFC3339)
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		log.Printf("dashcam obd: rows: %v", err)
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "obd store unavailable"})
		return
	}
	writeJSON(w, http.StatusOK, out)
}

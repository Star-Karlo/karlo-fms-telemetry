package vss

import (
	"encoding/json"
	"time"
)

// OBDReading is one snapshot of a camera's vehicle data — the truck's own
// OBD/CAN values plus the camera's supply voltage and odometer — as VSS last
// heard it.
//
// WHERE IT COMES FROM: the device list (findAll) carries, per camera, a
// `lastStatusJson` string — a whole JSON document of the camera's latest status
// report. Its `obd` block holds the truck's engine values. No extra VSS call is
// needed; the evidence poller already fetches this list every 90 s.
//
// IT IS A SNAPSHOT, not a stream: one reading per camera per list fetch, and
// only when the camera has reported since. Good for engine state, overheating,
// RPM and trends; not a continuous record for exact fuel accounting.
//
// UNITS, as far as real data confirms them (2026-12-04, camera 2595004360,
// read on both gtrack and vss.karlo.id):
//   - speed: 0.01 km/h. 3300 beside a 33.98 km/h GPS fix, 4900 beside 49.37.
//   - coolantsTemp: °C (83 on a running truck).
//   - rpm: rev/min.
//   - engineFuelRate, instanFuel: unit not documented; stored as reported.
//   - mileage.total: as reported (7,297,220 on a truck with 224,120 "today" —
//     metres would make that 7,297 km total, 224 km today; unconfirmed).
//
// A value of 0 is ambiguous: many fields read 0 on every report, which means
// the truck's ECU does not send them OR the value really is 0. They are stored
// as reported; Raw keeps the full status so a field can be re-read later.
type OBDReading struct {
	DeviceID     string
	ReportedAt   time.Time // the camera's report time (dtu), device-local WIB
	EngineOn     *bool
	RPM          *float64
	SpeedKmh     *float64
	CoolantC     *float64
	FuelRate     *float64 // engineFuelRate, unit unconfirmed
	InstantFuel  *float64 // instanFuel, unit unconfirmed
	SupplyVolts  *float64 // voltage.vcc — the truck's supply at the camera
	MileageTotal *float64 // mileage.total, unit unconfirmed
	Lat, Lon     *float64 // location at the same report
	Raw          json.RawMessage
}

// OBD extracts the vehicle-data snapshot from the device's last status.
// Returns false when the camera reported no OBD block (no cable, or a model
// without OBD) or the status carries no usable report time — without a time
// there is nothing to key the reading on.
func (d Device) OBD() (OBDReading, bool) {
	if d.LastStatusJSON == "" {
		return OBDReading{}, false
	}
	var st struct {
		DTU     string            `json:"dtu"`
		OBD     []map[string]any  `json:"obd"`
		Voltage struct{ VCC any } `json:"voltage"`
		Mileage struct {
			Total any `json:"total"`
		} `json:"mileage"`
		Location struct {
			Lat any `json:"latitude"`
			Lon any `json:"longitude"`
		} `json:"location"`
	}
	if err := json.Unmarshal([]byte(d.LastStatusJSON), &st); err != nil || len(st.OBD) == 0 {
		return OBDReading{}, false
	}
	at, err := time.ParseInLocation("2006-01-02 15:04:05", st.DTU, deviceZone)
	if err != nil {
		return OBDReading{}, false
	}
	o := st.OBD[0]
	r := OBDReading{
		DeviceID:     d.DeviceNo,
		ReportedAt:   at,
		RPM:          num(o["rpm"]),
		CoolantC:     num(o["coolantsTemp"]),
		FuelRate:     num(o["engineFuelRate"]),
		InstantFuel:  num(o["instanFuel"]),
		SupplyVolts:  num(st.Voltage.VCC),
		MileageTotal: num(st.Mileage.Total),
		Raw:          json.RawMessage(d.LastStatusJSON),
	}
	if s := num(o["speed"]); s != nil {
		kmh := *s / 100
		r.SpeedKmh = &kmh
	}
	if e := num(o["engine"]); e != nil {
		on := *e != 0
		r.EngineOn = &on
	}
	r.Lat, r.Lon = num(st.Location.Lat), num(st.Location.Lon)
	if r.Lat != nil && r.Lon != nil && *r.Lat == 0 && *r.Lon == 0 {
		r.Lat, r.Lon = nil, nil // no fix
	}
	return r, true
}

// num reads one of the vendor's string-or-number fields; nil when absent or
// not a number.
func num(v any) *float64 {
	if f, ok := toFloat(v); ok {
		return &f
	}
	return nil
}

package vss

import (
	"encoding/json"
	"testing"
	"time"
)

// A real device-list row from vss.karlo.id (camera 2595004360, 2026-12-04),
// trimmed to the fields that matter. Note lastStatusJson is a JSON STRING
// holding a JSON document, exactly as the vendor sends it.
const findAllRow = `{"deviceno":"2595004360","devicename":"2595004360","devicetype":"MC30-01","accessmode":5,
"lastStatusJson":"{\"deviceID\":\"2595004360\",\"dtu\":\"2026-12-04 15:00:10\",\"location\":{\"dtu\":\"2026-12-04 15:00:10\",\"speed\":\"49.37\",\"longitude\":\"112.145401\",\"latitude\":\"-7.031952\"},\"mileage\":{\"todayDay\":\"224120\",\"total\":\"7297220\"},\"obd\":[{\"totalMil\":\"0\",\"instanFuel\":\"0.19\",\"voltage\":\"0.00\",\"rpm\":\"1291\",\"speed\":\"4900\",\"coolantsTemp\":\"83\",\"engine\":\"1\",\"engineFuelRate\":\"0.0\",\"instanFuel2\":\"19.38\"}],\"voltage\":{\"vcc\":\"28.80\",\"bat\":\"4.90\"}}"}`

func decodeDevice(t *testing.T, raw string) Device {
	t.Helper()
	var d Device
	if err := json.Unmarshal([]byte(raw), &d); err != nil {
		t.Fatalf("decode device: %v", err)
	}
	return d
}

func TestOBDFromRealDeviceRow(t *testing.T) {
	r, ok := decodeDevice(t, findAllRow).OBD()
	if !ok {
		t.Fatal("expected an OBD reading")
	}
	if r.DeviceID != "2595004360" {
		t.Errorf("device %q", r.DeviceID)
	}
	// 15:00:10 device time is WIB: 08:00:10 UTC.
	if want := time.Date(2026, 12, 4, 8, 0, 10, 0, time.UTC); !r.ReportedAt.Equal(want) {
		t.Errorf("reported_at %v, want %v", r.ReportedAt.UTC(), want)
	}
	check := func(name string, got *float64, want float64) {
		t.Helper()
		if got == nil || *got != want {
			t.Errorf("%s = %v, want %v", name, got, want)
		}
	}
	check("rpm", r.RPM, 1291)
	check("speed_kmh", r.SpeedKmh, 49) // 4900 in 0.01 km/h; GPS said 49.37
	check("coolant_c", r.CoolantC, 83)
	check("fuel_rate", r.FuelRate, 0)
	check("instant_fuel", r.InstantFuel, 0.19)
	check("supply_volts", r.SupplyVolts, 28.8) // voltage.vcc, not the obd block's 0.00
	check("mileage_total", r.MileageTotal, 7297220)
	check("lat", r.Lat, -7.031952)
	check("lon", r.Lon, 112.145401)
	if r.EngineOn == nil || !*r.EngineOn {
		t.Errorf("engine_on = %v, want true", r.EngineOn)
	}
	if len(r.Raw) == 0 {
		t.Error("raw status not kept")
	}
}

func TestOBDAbsent(t *testing.T) {
	cases := map[string]string{
		"no status":     `{"deviceno":"x"}`,
		"no obd block":  `{"deviceno":"x","lastStatusJson":"{\"dtu\":\"2026-12-04 15:00:10\",\"voltage\":{\"vcc\":\"28.8\"}}"}`,
		"empty obd":     `{"deviceno":"x","lastStatusJson":"{\"dtu\":\"2026-12-04 15:00:10\",\"obd\":[]}"}`,
		"no time":       `{"deviceno":"x","lastStatusJson":"{\"obd\":[{\"rpm\":\"900\"}]}"}`,
		"broken status": `{"deviceno":"x","lastStatusJson":"{not json"}`,
	}
	for name, raw := range cases {
		if _, ok := decodeDevice(t, raw).OBD(); ok {
			t.Errorf("%s: expected no reading", name)
		}
	}
}

func TestOBDEngineOffAndNoFix(t *testing.T) {
	raw := `{"deviceno":"x","lastStatusJson":"{\"dtu\":\"2026-12-04 15:00:10\",\"location\":{\"latitude\":\"0\",\"longitude\":\"0\"},\"obd\":[{\"engine\":\"0\",\"rpm\":\"0\"}]}"}`
	r, ok := decodeDevice(t, raw).OBD()
	if !ok {
		t.Fatal("expected a reading")
	}
	if r.EngineOn == nil || *r.EngineOn {
		t.Errorf("engine_on = %v, want false", r.EngineOn)
	}
	if r.Lat != nil || r.Lon != nil {
		t.Errorf("0,0 is no fix, want nil position; got %v,%v", r.Lat, r.Lon)
	}
	if r.CoolantC != nil {
		t.Errorf("absent field must be nil, got %v", *r.CoolantC)
	}
}

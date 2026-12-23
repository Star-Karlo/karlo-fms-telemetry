package dashcam

import (
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"strings"
	"testing"
)

// realMC30 is what camera 2595003744 (MC30-01) reported on 2026-12-11 for the
// segments the catalog uses, taken from the command log.
func realMC30(t *testing.T) map[string]json.RawMessage {
	t.Helper()
	b, err := os.ReadFile("testdata/mc30-01-settings.json")
	if err != nil {
		t.Fatal(err)
	}
	var segs map[string]json.RawMessage
	if err := json.Unmarshal(b, &segs); err != nil {
		t.Fatal(err)
	}
	return segs
}

func mc30(t *testing.T) *Catalog {
	t.Helper()
	c, ok := CatalogFor("MC30-01")
	if !ok {
		t.Fatal("no MC30-01 catalog")
	}
	return c
}

func allEntries(c *Catalog) []*CatalogEntry {
	out := make([]*CatalogEntry, len(c.Entries))
	for i := range c.Entries {
		out[i] = &c.Entries[i]
	}
	return out
}

func TestCatalogEntriesAreComplete(t *testing.T) {
	c := mc30(t)
	if len(c.Entries) < 50 {
		t.Fatalf("%d entries; the MC30-01 catalog should cover DMS, ADAS, speed, G-sensor, overtime and voice", len(c.Entries))
	}
	for _, e := range c.Entries {
		if e.Key == "" || e.Group == "" || e.LabelEN == "" || e.LabelID == "" || e.Segment == "" || e.Path == "" {
			t.Errorf("%+v: every entry needs key, group, both labels, segment and path", e)
		}
		if !strings.HasPrefix(e.Key, e.Group+".") {
			t.Errorf("%s: key must start with its group %s", e.Key, e.Group)
		}
		if e.Level != LevelBasic && e.Level != LevelAdvanced {
			t.Errorf("%s: level %q", e.Key, e.Level)
		}
		switch e.Type {
		case TypeBool:
		case TypeEnum:
			if len(e.Options) == 0 {
				t.Errorf("%s: an enum needs options", e.Key)
			}
		case TypeInt, TypeFloat:
			if e.Min == nil || e.Max == nil {
				t.Errorf("%s: a number needs a range", e.Key)
			}
		default:
			t.Errorf("%s: type %q", e.Key, e.Type)
		}
		if !e.Confirmed && e.Note == "" {
			t.Errorf("%s: an unconfirmed entry must say what is unknown", e.Key)
		}
		if neverWritable[strings.ToUpper(e.Segment)] {
			t.Errorf("%s lives in never-writable segment %s", e.Key, e.Segment)
		}
	}
	if a, _ := CatalogFor("mc30-01h"); a != c {
		t.Error("MC30-01H must resolve to the MC30-01 catalog, in any case")
	}
	if _, ok := CatalogFor("ME40-02"); ok {
		t.Error("a model without a catalog must not get one")
	}
}

// Every catalog path exists on a real MC30-01 and reads cleanly.
func TestCatalogMatchesARealCamera(t *testing.T) {
	c := mc30(t)
	values, missing := valuesFrom(allEntries(c), realMC30(t))
	for k, why := range missing {
		t.Errorf("%s: %s", k, why)
	}
	// Karlo's standard sheet, as the vendor set it on this camera.
	for k, want := range map[string]any{
		"dms.smoking.enabled":                 true,
		"dms.smoking.min_speed_kmh":           int64(20),
		"dms.smoking.interval_s":              int64(300),
		"dms.smoking.trigger_hold_s":          3.0,
		"dms.eyes_closed.interval_s":          int64(10),
		"adas.fcw.min_speed_kmh":              int64(30),
		"adas.hmw.interval_s":                 int64(30),
		"overtime.alarm_after_min":            int64(240),
		"speed.harsh_braking.limit_kmh_per_s": int64(10),
		"dms.phone.pre_record_s":              int64(5),
		"adas.ldw.pre_record_s":               int64(5),
		"dms.eyes_closed_severe.pre_record_s": int64(5),
		"dms.fatigue.pre_record_s":            int64(5),
		"dms.yawning_severe.pre_record_s":     int64(5),
	} {
		if values[k] != want {
			t.Errorf("%s = %#v, want %#v", k, values[k], want)
		}
	}
}

func TestCatalogValueChecks(t *testing.T) {
	c := mc30(t)
	good := map[string]any{
		"dms.smoking.interval_s":     json.Number("120"),
		"dms.smoking.voice_warning":  true,
		"dms.smoking.trigger_hold_s": 2.5,
		"dms.phone.enabled":          false,
		"overtime.mode":              float64(1),
		"voice.volume":               json.Number("3"),
		"adas.fcw.pre_record_s":      json.Number("8"),
	}
	changes, err := c.changesFor(good)
	if err != nil {
		t.Fatal(err)
	}
	smoke := changes["DMS"]["smoke_alarm"].(map[string]any)
	if smoke["delay"] != "120" || smoke["linkBuzzer"] != "1" || smoke["AlmTrigerHoldTime"] != "2.5" {
		t.Errorf("smoke_alarm changes = %v", smoke)
	}
	if changes["DMS"]["call_alarm"].(map[string]any)["enable"] != "0" ||
		changes["OVERTIME_DRIVING"]["workMode"] != "1" || changes["LANGUAGE"]["VoiceVolume"] != "3" ||
		changes["ADAS"]["fcw_alarm"].(map[string]any)["holdtime"] != "8" {
		t.Errorf("changes = %v", changes)
	}

	for name, tc := range map[string]struct {
		values    map[string]any
		forbidden bool
	}{
		"unknown key":          {map[string]any{"dms.smokin.interval_s": 1}, true},
		"unconfirmed setting":  {map[string]any{"gsensor.impact.limit_raw": 50}, true},
		"severe eye closure":   {map[string]any{"dms.eyes_closed_severe.pre_record_s": 8}, true},
		"fatigue":              {map[string]any{"dms.fatigue.pre_record_s": 8}, true},
		"severe yawning":       {map[string]any{"dms.yawning_severe.pre_record_s": 8}, true},
		"above the range":      {map[string]any{"voice.volume": 9}, false},
		"below the range":      {map[string]any{"dms.smoking.trigger_hold_s": 0.1}, false},
		"pre-record too long":  {map[string]any{"dms.phone.pre_record_s": 31}, false},
		"fraction for a whole": {map[string]any{"dms.smoking.interval_s": 1.5}, false},
		"text for a number":    {map[string]any{"dms.smoking.interval_s": "300"}, false},
		"number for on/off":    {map[string]any{"dms.smoking.enabled": 1}, false},
		"not an option":        {map[string]any{"overtime.mode": 7}, false},
		"nothing":              {map[string]any{}, false},
	} {
		_, err := c.changesFor(tc.values)
		if err == nil {
			t.Errorf("%s: accepted", name)
			continue
		}
		if errors.Is(err, errNotWritable) != tc.forbidden {
			t.Errorf("%s: %v; forbidden=%v", name, err, tc.forbidden)
		}
	}
}

// The range holds whether or not the setting is confirmed yet.
func TestDrowsinessPreRecordRange(t *testing.T) {
	c := mc30(t)
	for _, key := range []string{"dms.eyes_closed_severe.pre_record_s", "dms.fatigue.pre_record_s", "dms.yawning_severe.pre_record_s"} {
		e, ok := c.Entry(key)
		if !ok {
			t.Fatalf("no %s", key)
		}
		if v, err := e.toCamera(30); err != nil || v != "30" {
			t.Errorf("%s 30: %v %v", key, v, err)
		}
		if _, err := e.toCamera(31); err == nil {
			t.Errorf("%s: 31 accepted", key)
		}
	}
}

func seedMC30(t *testing.T, fake interface {
	SetSegment(string, string, map[string]any)
}, device string) {
	t.Helper()
	for name, raw := range realMC30(t) {
		var seg map[string]any
		if err := json.Unmarshal(raw, &seg); err != nil {
			t.Fatal(err)
		}
		fake.SetSegment(device, name, seg)
	}
}

func TestCatalogEndpoints(t *testing.T) {
	_, fake, r := controlHandler(t) // VSS_SETTINGS_WRITABLE empty: raw writes off
	seedMC30(t, fake, "CAM1")

	rec := call(t, r, http.MethodGet, "/v1/dashcams/settings-catalog", nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"MC30-01"`) {
		t.Fatalf("models: %d %s", rec.Code, rec.Body)
	}
	if rec := call(t, r, http.MethodGet, "/v1/dashcams/settings-catalog?model=XX-1", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("unknown model: %d", rec.Code)
	}
	rec = call(t, r, http.MethodGet, "/v1/dashcams/CAM1/settings-catalog", nil)
	var cat Catalog
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &cat) != nil || cat.Model != "MC30-01" || len(cat.Entries) == 0 {
		t.Fatalf("device catalog: %d %s", rec.Code, rec.Body)
	}
	if rec := call(t, r, http.MethodGet, "/v1/dashcams/NOPE/settings-catalog", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("unknown device: %d", rec.Code)
	}

	rec = call(t, r, http.MethodGet, "/v1/dashcams/CAM1/settings/values?actor=fms:user:1&keys=dms.smoking.*,voice.volume", nil)
	var got SettingValuesResponse
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &got) != nil {
		t.Fatalf("values: %d %s", rec.Code, rec.Body)
	}
	if got.Values["dms.smoking.interval_s"] != float64(300) || got.Values["dms.smoking.enabled"] != true ||
		got.Values["voice.volume"] == nil || len(got.Missing) != 0 || got.Values["dms.phone.enabled"] != nil {
		t.Fatalf("values = %+v", got)
	}
	if rec := call(t, r, http.MethodGet, "/v1/dashcams/CAM1/settings/values?actor=a&keys=dms.nope", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("unknown key: %d", rec.Code)
	}

	// Writes: refused before anything reaches the camera.
	put := func(values map[string]any) int {
		return call(t, r, http.MethodPut, "/v1/dashcams/CAM1/settings/values", PutSettingValuesRequest{Actor: "fms:user:1", Values: values}).Code
	}
	if code := put(map[string]any{"gsensor.impact.limit_raw": 50}); code != http.StatusForbidden {
		t.Fatalf("unconfirmed: %d", code)
	}
	if code := put(map[string]any{"dms.fatigue.pre_record_s": 8}); code != http.StatusForbidden {
		t.Fatalf("not proven on a camera: %d", code)
	}
	if code := put(map[string]any{"voice.volume": 9}); code != http.StatusBadRequest {
		t.Fatalf("out of range: %d", code)
	}
	// A good write needs the database to record it (and is not governed by
	// VSS_SETTINGS_WRITABLE, which is empty here).
	if code := put(map[string]any{"voice.volume": 3}); code != http.StatusServiceUnavailable {
		t.Fatalf("no database: %d", code)
	}
	for _, c := range fake.Commands() {
		if c.Kind == "settings" {
			t.Fatalf("nothing may be written: %+v", c)
		}
	}
}

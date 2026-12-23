package commandlog

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func asJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func TestTrackerChanges(t *testing.T) {
	got := trackerChanges("FMB920", []byte(`{"report.moving_interval_s":60}`),
		[]byte(`{"10050":"90","10150":"300","10250":"90"}`), []byte(`{"10050":"60","10150":"60","10250":"60"}`))
	want := `[{"key":"report.moving_interval_s","label_en":"Record interval while moving","label_id":"Jeda rekam saat berjalan","unit":"s",` +
		`"requested":60,"before":{"10050":"90","10150":"300","10250":"90"},"after":60}]`
	if asJSON(got) != want {
		t.Fatalf("got  %s\nwant %s", asJSON(got), want)
	}
	// Not connected yet: what was asked for shows, with nothing read.
	got = trackerChanges("FMB150", []byte(`{"can.fuel_consumed":true}`), nil, nil)
	if len(got) != 1 || got[0].Requested != true || got[0].Before != nil || got[0].After != nil {
		t.Fatalf("waiting: %s", asJSON(got))
	}
	if got := trackerChanges("GONE", []byte(`{}`), nil, nil); got == nil || len(got) != 0 {
		t.Fatalf("unknown model: %v", got)
	}
}

func TestCameraChanges(t *testing.T) {
	got := cameraChanges(
		[]byte(`{"settings":{"DMS":{"smoke_alarm":{"delay":299}},"RECORD":{"odd":7}}}`),
		[]byte(`{"DMS":{"smoke_alarm":{"delay":"300","enable":"1"},"call_alarm":{"enable":"1"}},"RECORD":{"odd":"5"}}`),
		[]byte(`{"DMS":{"smoke_alarm":{"delay":"299","enable":"1"},"call_alarm":{"enable":"0"}},"RECORD":{"odd":"7"}}`))
	type row struct{ key, requested, before, after string }
	var rows []row
	for _, c := range got {
		if c.LabelEN == "" || c.LabelID == "" {
			t.Errorf("%s has no label", c.Key)
		}
		rows = append(rows, row{c.Key, asJSON(c.Requested), asJSON(c.Before), asJSON(c.After)})
	}
	want := []row{
		{"RECORD.odd", `"7"`, `"5"`, `"7"`},            // no Karlo key: the camera's own name
		{"dms.phone.enabled", "null", "true", "false"}, // moved, though nobody asked
		{"dms.smoking.interval_s", "299", "300", "299"},
	}
	if !slices.Equal(rows, want) {
		t.Fatalf("got  %+v\nwant %+v", rows, want)
	}
	// Failed before anything was read back: only what was asked for.
	got = cameraChanges([]byte(`{"settings":{"SPEED":{"idle":{"limit":"5"}}}}`), []byte(`{"SPEED":{"idle":{"limit":"3","enable":"1"}}}`), nil)
	if len(got) != 1 || got[0].After != nil || asJSON(got[0].Before) != "3" {
		t.Fatalf("failed write: %s", asJSON(got))
	}
}

func TestList(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL to run")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	exec := func(sql string) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	clean := func() {
		exec(`DELETE FROM tracker_setting_targets WHERE job_id LIKE 'cl-%'`)
		exec(`DELETE FROM tracker_setting_jobs WHERE id LIKE 'cl-%'`)
		exec(`DELETE FROM dashcam_control_jobs WHERE id LIKE 'cl-%'`)
		exec(`DELETE FROM dashcam_commands WHERE actor LIKE 'Test:cl%'`)
	}
	clean()
	t.Cleanup(clean)
	exec(`INSERT INTO tracker_setting_jobs (id, kind, settings, actor, created_at, expires_at)
		VALUES ('cl-1', 'write', '{"report.moving_interval_s":60}', 'Test:cl1', '2020-01-01T03:00:00.123456Z', '2020-01-02Z')`)
	exec(`INSERT INTO tracker_setting_targets (job_id, imei, model, params, status, before, after)
		VALUES ('cl-1', '350000000000001', 'FMX920', '{10050,10150,10250}', 'done', '{"10050":"90","10150":"90","10250":"90"}', '{"10050":"60","10150":"60","10250":"60"}'),
		       ('cl-1', '350000000000002', 'FMX920', '{10050,10150,10250}', 'expired', NULL, NULL)`)
	exec(`INSERT INTO dashcam_commands (device_id, kind, actor, request, before, result, outcome, error, created_at) VALUES
		('CL-CAM', 'settings', 'Test:cl2', '{"settings":{"SPEED":{"idle":{"limit":"5"}}}}', '{"SPEED":{"idle":{"limit":"3"}}}', '{"SPEED":{"idle":{"limit":"5"}}}', 'ok', NULL, '2020-01-01T04:00:00Z'),
		('CL-CAM', 'settings_read', 'Test:cl2', '["SPEED"]', NULL, '{"SPEED":{}}', 'ok', NULL, '2020-01-01T02:00:00Z'),
		('CL-CAM', 'text', 'Test:cl2', '{"content":"Istirahat"}', NULL, NULL, 'offline', 'camera offline', '2020-01-01T01:00:00Z')`)
	exec(`INSERT INTO dashcam_control_jobs (id, kind, payload, actor, created_at, expires_at)
		VALUES ('cl-2', 'settings', '{"settings":{"LANGUAGE":{"VoiceVolume":"4"}}}', 'Test:cl3', '2020-01-01T05:00:00Z', '2020-01-02Z')`)
	exec(`INSERT INTO dashcam_control_targets (job_id, device_id, status, session_id) VALUES
		('cl-2', 'CL-CAM2', 'expired', 'cl-s1'), ('cl-2', 'CL-CAM3', 'done', 'cl-s2')`) // done: its row is in dashcam_commands

	// Refused when the job was made (0 attempts): only here. Failed after a send:
	// its row is in dashcam_commands, and must not show twice.
	exec(`INSERT INTO dashcam_control_jobs (id, kind, payload, actor, created_at, expires_at)
		VALUES ('cl-3', 'settings', '{"settings":{"DMS":{"call_alarm":{"holdtime":"8"}}}}', 'Test:cl4', '2020-01-03T05:00:00Z', '2020-01-04Z')`)
	exec(`INSERT INTO dashcam_control_targets (job_id, device_id, status, attempts, last_error, session_id) VALUES
		('cl-3', 'CL-CAM4', 'failed', 0, 'VSS has no device CL-CAM4', 'cl-s3'), ('cl-3', 'CL-CAM5', 'failed', 3, 'refused', 'cl-s4')`)
	exec(`INSERT INTO dashcam_commands (device_id, kind, actor, job_id, request, outcome, error, created_at) VALUES
		('CL-CAM5', 'settings', 'Test:cl4', 'cl-3', '{"settings":{"DMS":{"call_alarm":{"holdtime":"8"}}}}', 'failed', 'refused', '2020-01-03T04:00:00Z')`)

	allowed := true
	r := chi.NewRouter()
	NewHandler(pool, func(*http.Request) bool { return allowed }).Routes(r)
	get := func(q string) (int, Page) {
		t.Helper()
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/command-log?"+q, nil))
		var p Page
		_ = json.Unmarshal(w.Body.Bytes(), &p)
		return w.Code, p
	}
	devices := func(p Page) (out []string) {
		for _, e := range p.Items {
			out = append(out, e.DeviceID+" "+e.Action+" "+e.Status)
		}
		return
	}
	const day = "from=2020-01-01T00:00:00Z&to=2020-01-02T00:00:00Z"

	_, all := get(day)
	want := []string{"CL-CAM2 write expired", "CL-CAM write done", "350000000000002 write expired", "350000000000001 write done",
		"CL-CAM read done", "CL-CAM other offline"}
	if !slices.Equal(devices(all), want) || all.NextCursor != nil {
		t.Fatalf("got %v, next %v", devices(all), all.NextCursor)
	}
	if c := all.Items[1].Changes; len(c) != 1 || c[0].Key != "speed.idle.limit_kmh" || asJSON(c[0].After) != "5" {
		t.Fatalf("camera write: %s", asJSON(c))
	}
	if x := all.Items[5]; x.Text == nil || *x.Text != "Istirahat" || asJSON(x.Changes) != "[]" || x.Error == nil {
		t.Fatalf("text: %s", asJSON(x))
	}
	if x := all.Items[4]; x.Error != nil || x.Text != nil || x.Model != nil {
		t.Fatalf("a row kept the previous row's values: %s", asJSON(x))
	}

	_, failed := get("from=2020-01-03T00:00:00Z&to=2020-01-04T00:00:00Z&status=failed")
	if got := devices(failed); !slices.Equal(got, []string{"CL-CAM4 write failed", "CL-CAM5 write failed"}) {
		t.Fatalf("failed: %v", got)
	}
	if x := failed.Items[0]; x.Error == nil || *x.Error != "VSS has no device CL-CAM4" ||
		len(x.Changes) != 1 || x.Changes[0].Key != "dms.phone.pre_record_s" || asJSON(x.Changes[0].Requested) != "8" {
		t.Fatalf("refused camera: %s", asJSON(x))
	}

	// Page by page gives the same rows, also where two share one timestamp.
	var paged []string
	for cursor, n := "", 0; n < 10; n++ {
		_, p := get(day + "&limit=1&cursor=" + cursor)
		paged = append(paged, devices(p)...)
		if p.NextCursor == nil {
			break
		}
		cursor = *p.NextCursor
	}
	if !slices.Equal(paged, want) {
		t.Fatalf("paged %v", paged)
	}

	for q, n := range map[string]int{"source=tracker": 2, "device=CL-CAM": 3, "actor=test:CL2": 3, "action=write": 4,
		"status=expired": 2, "source=dashcam&action=write&status=done": 1, "actor=%25": 0} {
		if _, p := get(day + "&" + q); len(p.Items) != n {
			t.Errorf("%s: %v, want %d", q, devices(p), n)
		}
	}
	// from is included, to is not; WIB offsets work.
	if _, p := get("actor=test:cl&from=" + url.QueryEscape("2020-01-01T08:00:00+07:00") + "&to=" + url.QueryEscape("2020-01-01T09:00:00+07:00")); len(p.Items) != 1 {
		t.Errorf("WIB hour: %v", devices(p))
	}
	for _, q := range []string{"source=x", "action=x", "status=ok", "from=today", "limit=0", "limit=501", "cursor=x"} {
		if code, _ := get(q); code != http.StatusBadRequest {
			t.Errorf("%s: %d, want 400", q, code)
		}
	}
	allowed = false
	if code, _ := get(""); code != http.StatusUnauthorized {
		t.Errorf("no key: %d", code)
	}
}

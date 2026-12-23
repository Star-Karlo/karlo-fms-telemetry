package dashcam

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/karlo/fms/internal/vss"
	"github.com/karlo/fms/internal/vss/vsstest"
)

// controlDB wires control to a database with migration 0028 and to the fake
// platform, serving the endpoints on a real listener so the fake's voice
// delivery reports can reach them. Skips without TEST_DATABASE_URL.
func controlDB(t *testing.T) (*Control, *vsstest.Fake, string, *pgxpool.Pool) {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set TEST_DATABASE_URL to run")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(pool.Close)
	clean := func() {
		_, _ = pool.Exec(ctx, `DELETE FROM dashcam_control_jobs WHERE actor LIKE 'test:%'`)
		_, _ = pool.Exec(ctx, `DELETE FROM dashcam_commands WHERE actor LIKE 'test:%'`)
	}
	clean()
	t.Cleanup(clean)

	fake := vsstest.New("TCAM1", "TCAM2")
	vsrv := httptest.NewServer(fake.Handler())
	t.Cleanup(vsrv.Close)
	client := vss.New(vss.Config{BaseURL: vsrv.URL, Username: "u", Password: "p"})

	r := chi.NewRouter()
	api := httptest.NewServer(r)
	t.Cleanup(api.Close)
	ctl := NewControl(client, pool, ControlConfig{Writable: []string{"SPEED"}, CallbackBase: api.URL, CallbackSecret: "s3cret"})
	NewHandler(client, func(*http.Request) bool { return true }, "b", nil, pool).
		WithControl(ctl, func(*http.Request) (string, bool) { return "test", true }).Routes(r)
	return ctl, fake, api.URL, pool
}

func targetStatus(t *testing.T, pool *pgxpool.Pool, jobID, device string) (string, int) {
	t.Helper()
	var s string
	var n int
	if err := pool.QueryRow(context.Background(),
		`SELECT status, attempts FROM dashcam_control_targets WHERE job_id = $1 AND device_id = $2`, jobID, device).Scan(&s, &n); err != nil {
		t.Fatalf("target %s/%s: %v", jobID, device, err)
	}
	return s, n
}

// A text job waits for the offline camera, and offline time does not use up
// its attempts.
func TestControlJobWaitsForOfflineCamera(t *testing.T) {
	ctl, fake, _, pool := controlDB(t)
	ctx := context.Background()
	fake.SetOffline("TCAM2", true)

	id, err := ctl.createJob(ctx, KindText, Payload{Content: "Istirahat", Speak: true}, "test:u1", []string{"TCAM1", "TCAM2"}, nil, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	ctl.tick(ctx)
	if s, _ := targetStatus(t, pool, id, "TCAM1"); s != statusDone {
		t.Fatalf("online camera: %s", s)
	}
	if s, n := targetStatus(t, pool, id, "TCAM2"); s != statusPending || n != 0 {
		t.Fatalf("offline camera: %s after %d attempts; want pending, 0", s, n)
	}

	ctl.tick(ctx) // still offline: not even tried
	fake.SetOffline("TCAM2", false)
	ctl.tick(ctx)
	if s, n := targetStatus(t, pool, id, "TCAM2"); s != statusDone || n != 1 {
		t.Fatalf("camera back online: %s after %d attempts", s, n)
	}
	texts := 0
	for _, c := range fake.Commands() {
		if c.Kind == "text" && c.Detail == "2:Istirahat" {
			texts++
		}
	}
	if texts != 2 {
		t.Fatalf("each camera gets the text once; got %d sends", texts)
	}
	var logged int
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM dashcam_commands WHERE job_id = $1 AND outcome = 'ok'`, id).Scan(&logged)
	if logged != 2 {
		t.Fatalf("audit rows ok = %d", logged)
	}
}

// A job whose camera never comes online expires.
func TestControlJobExpires(t *testing.T) {
	ctl, fake, _, pool := controlDB(t)
	ctx := context.Background()
	fake.SetOffline("TCAM1", true)
	id, err := ctl.createJob(ctx, KindText, Payload{Content: "x"}, "test:u1", []string{"TCAM1"}, nil, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = pool.Exec(ctx, `UPDATE dashcam_control_jobs SET expires_at = now() - interval '1 second' WHERE id = $1`, id)
	ctl.tick(ctx)
	if s, _ := targetStatus(t, pool, id, "TCAM1"); s != statusExpired {
		t.Fatalf("status %s", s)
	}
}

// A settings write records the values before and after.
func TestSettingsWriteIsAudited(t *testing.T) {
	_, fake, api, pool := controlDB(t)
	body := strings.NewReader(`{"actor":"test:u1","settings":{"SPEED":{"harshbraking":{"limit":12}}}}`)
	req, _ := http.NewRequest(http.MethodPut, api+"/v1/dashcams/TCAM1/settings", body)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var got PutSettingsResponse
	_ = json.NewDecoder(resp.Body).Decode(&got)
	if resp.StatusCode != http.StatusOK || !got.Applied {
		t.Fatalf("code %d %+v", resp.StatusCode, got)
	}
	if v, _ := fake.Setting("TCAM1", "SPEED", "harshbraking"); fmt.Sprint(v) != "map[enable:1 limit:12]" {
		t.Fatalf("camera holds %v; want limit 12 and enable kept", v)
	}
	var before, after string
	if err := pool.QueryRow(context.Background(), `
SELECT before->'SPEED'->'harshbraking'->>'limit', result->'SPEED'->'harshbraking'->>'limit'
FROM dashcam_commands WHERE device_id = 'TCAM1' AND kind = 'settings' AND actor = 'test:u1'`).Scan(&before, &after); err != nil {
		t.Fatal(err)
	}
	if before != "10" || after != "12" {
		t.Fatalf("audit before %s after %s", before, after)
	}
}

// Voice: upload, deliver through a job, and the delivery report finishes it.
func TestVoiceDeliveryFinishesOnReport(t *testing.T) {
	ctl, _, api, pool := controlDB(t)
	ctx := context.Background()
	if err := ctl.vss.AddVoiceFile(ctx, "kvtest", "safety", ctl.callbackURL(), "safety.tar", []byte("tar")); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(ctl.callbackURL(), api) {
		t.Fatalf("callback %s", ctl.callbackURL())
	}
	id, err := ctl.createJob(ctx, KindVoiceIssue, Payload{VoicePackageNo: "kvtest"}, "test:u1", []string{"TCAM1"}, nil, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	ctl.tick(ctx)
	deadline := time.Now().Add(3 * time.Second)
	for {
		s, _ := targetStatus(t, pool, id, "TCAM1")
		if s == statusDone {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("status %s; the fake's delivery report never finished it", s)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// A write by Karlo key reaches the camera's own fields, keeps the rest of the
// alert group, needs nothing in VSS_SETTINGS_WRITABLE (only SPEED is there)
// and answers before and after by key.
func TestCatalogWriteByKey(t *testing.T) {
	_, fake, api, pool := controlDB(t)
	seedMC30(t, fake, "TCAM1")
	body := strings.NewReader(`{"actor":"test:u1","values":{"dms.smoking.interval_s":299,"voice.volume":3}}`)
	req, _ := http.NewRequest(http.MethodPut, api+"/v1/dashcams/TCAM1/settings/values", body)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var got PutSettingValuesResponse
	_ = json.NewDecoder(resp.Body).Decode(&got)
	if resp.StatusCode != http.StatusOK || !got.Applied {
		t.Fatalf("code %d %+v", resp.StatusCode, got)
	}
	if got.Before["dms.smoking.interval_s"] != float64(300) || got.After["dms.smoking.interval_s"] != float64(299) ||
		got.After["voice.volume"] != float64(3) {
		t.Fatalf("before %v after %v", got.Before, got.After)
	}
	smoke, _ := fake.Setting("TCAM1", "DMS", "smoke_alarm")
	if m, _ := smoke.(map[string]any); m["delay"] != "299" || m["enable"] != "1" || m["limit"] != "20" {
		t.Fatalf("camera smoke_alarm = %v; want delay 299 and the rest kept", smoke)
	}
	var n int
	if err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM dashcam_commands WHERE device_id = 'TCAM1' AND kind = 'settings' AND actor = 'test:u1' AND outcome = 'ok'`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("audit rows %d %v", n, err)
	}
}

// A raw write naming a field the camera does not have is the caller's
// mistake: 400, not "camera platform unreachable".
func TestRawWriteOfUnknownFieldIs400(t *testing.T) {
	_, _, api, _ := controlDB(t)
	body := strings.NewReader(`{"actor":"test:u1","settings":{"SPEED":{"harshbrakin":{"limit":"12"}}}}`)
	req, _ := http.NewRequest(http.MethodPut, api+"/v1/dashcams/TCAM1/settings", body)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("code %d; want 400", resp.StatusCode)
	}
}

// An alert voice package goes to the listed cameras through one VSS delivery
// task, and each camera gets a command log row.
func TestAlertVoiceDeliveryIsAudited(t *testing.T) {
	_, fake, api, pool := controlDB(t)
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	_ = mw.WriteField("name", "test voice")
	_ = mw.WriteField("actor", "test:u1")
	fw, _ := mw.CreateFormFile("file", "voice.tar")
	_, _ = fw.Write(voiceTar(t, "call.pcm"))
	_ = mw.Close()
	resp, err := http.Post(api+"/v1/dashcams/alert-voice-packages", mw.FormDataContentType(), &buf)
	if err != nil {
		t.Fatal(err)
	}
	var pkg AlertVoiceUploaded
	_ = json.NewDecoder(resp.Body).Decode(&pkg)
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("upload: code %d", resp.StatusCode)
	}

	post := func(body string) *http.Response {
		t.Helper()
		resp, err := http.Post(api+"/v1/dashcams/alert-voice-packages/"+pkg.ID+"/deliveries", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	// A camera VSS does not know is refused before anything is sent.
	resp = post(`{"actor":"test:u1","device_ids":["TCAM1","NOPE"]}`)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest || len(fake.Tasks()) != 0 {
		t.Fatalf("unknown camera: code %d, %d tasks", resp.StatusCode, len(fake.Tasks()))
	}
	resp = post(`{"actor":"test:u1","device_ids":["TCAM1","TCAM2","TCAM1"],"expires_in_hours":24,"retries":5}`)
	var got AlertVoiceDeliveryCreated
	_ = json.NewDecoder(resp.Body).Decode(&got)
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated || got.ID == "" || got.State != "sending" || len(got.DeviceIDs) != 2 {
		t.Fatalf("deliver: code %d %+v", resp.StatusCode, got)
	}
	tasks := fake.Tasks()
	if len(tasks) != 1 || tasks[0].Retries != 5 || len(tasks[0].Devices) != 2 || len(tasks[0].Expires) != len("2006-01-02 15:04:05") {
		t.Fatalf("VSS tasks %+v", tasks)
	}
	var n int
	if err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM dashcam_commands WHERE kind = 'alert_voice_package' AND actor = 'test:u1' AND outcome = 'ok'
		 AND request->>'delivery_id' = $1`, got.ID).Scan(&n); err != nil || n != 2 {
		t.Fatalf("audit rows %d %v; want one per camera", n, err)
	}

	// Each camera's progress, then the delivery removed.
	resp, err = http.Get(api + "/v1/dashcams/alert-voice-deliveries/" + got.ID)
	if err != nil {
		t.Fatal(err)
	}
	var status AlertVoiceDeliveryStatus
	_ = json.NewDecoder(resp.Body).Decode(&status)
	resp.Body.Close()
	var devices []map[string]any
	_ = json.Unmarshal(status.Devices, &devices)
	if resp.StatusCode != http.StatusOK || len(devices) != 2 {
		t.Fatalf("status: code %d %s", resp.StatusCode, status.Devices)
	}
	req, _ := http.NewRequest(http.MethodDelete, api+"/v1/dashcams/alert-voice-deliveries/"+got.ID+"?actor=test:u1", nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent || len(fake.Tasks()) != 0 {
		t.Fatalf("delete: code %d, %d tasks", resp.StatusCode, len(fake.Tasks()))
	}
}

// postJob queues a control job over HTTP and returns the status code and job id.
func postJob(t *testing.T, api, body string) (int, string) {
	t.Helper()
	resp, err := http.Post(api+"/v1/dashcams/control-jobs", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var got ControlJobAccepted
	_ = json.NewDecoder(resp.Body).Decode(&got)
	return resp.StatusCode, got.JobID
}

// holdtime is an alert's pre-record field as the fake camera holds it.
func holdtime(t *testing.T, fake *vsstest.Fake, device, alert string) any {
	t.Helper()
	v, _ := fake.Setting(device, "DMS", alert)
	group, ok := v.(map[string]any)
	if !ok {
		t.Fatalf("%s has no DMS %s: %v", device, alert, v)
	}
	return group["holdtime"]
}

// A job by Karlo key is stored as the camera's own fields, needs nothing in
// VSS_SETTINGS_WRITABLE, and waits for an offline camera.
func TestSettingValuesJob(t *testing.T) {
	ctl, fake, api, pool := controlDB(t)
	ctx := context.Background()
	seedMC30(t, fake, "TCAM1")
	seedMC30(t, fake, "TCAM2")
	fake.SetOffline("TCAM2", true)

	lists := fake.DeviceLists.Load()
	code, id := postJob(t, api, `{"kind":"setting_values","actor":"test:u1","device_ids":["TCAM1","TCAM2"],
		"values":{"dms.phone.pre_record_s":8},"settings":{"SPEED":{"unit":"1"}},"content":"x"}`)
	if code != http.StatusAccepted {
		t.Fatalf("code %d", code)
	}
	if n := fake.DeviceLists.Load() - lists; n != 1 {
		t.Fatalf("%d device-list calls; want one for the whole job", n)
	}
	var kind, payload string
	if err := pool.QueryRow(ctx, `SELECT kind, payload::text FROM dashcam_control_jobs WHERE id = $1`, id).Scan(&kind, &payload); err != nil {
		t.Fatal(err)
	}
	if kind != KindSettings || payload != `{"settings": {"DMS": {"call_alarm": {"holdtime": "8"}}}}` {
		t.Fatalf("stored %s %s; want only the camera's fields", kind, payload)
	}

	ctl.tick(ctx)
	if s, _ := targetStatus(t, pool, id, "TCAM1"); s != statusDone || holdtime(t, fake, "TCAM1", "call_alarm") != "8" {
		t.Fatalf("online camera: %s, holds %v", s, holdtime(t, fake, "TCAM1", "call_alarm"))
	}
	if s, n := targetStatus(t, pool, id, "TCAM2"); s != statusPending || n != 0 || holdtime(t, fake, "TCAM2", "call_alarm") != "5" {
		t.Fatalf("offline camera: %s after %d attempts", s, n)
	}
	fake.SetOffline("TCAM2", false)
	ctl.tick(ctx)
	if s, _ := targetStatus(t, pool, id, "TCAM2"); s != statusDone || holdtime(t, fake, "TCAM2", "call_alarm") != "8" {
		t.Fatalf("camera back online: %s, holds %v", s, holdtime(t, fake, "TCAM2", "call_alarm"))
	}
}

// One camera that cannot take settings by key does not stop the others.
func TestSettingValuesJobSkipsUnusableCameras(t *testing.T) {
	ctl, fake, api, pool := controlDB(t)
	ctx := context.Background()
	seedMC30(t, fake, "TCAM1")
	fake.DeviceTypes = map[string]string{"TCAM2": "XX-1"}

	code, id := postJob(t, api, `{"kind":"setting_values","actor":"test:u1","device_ids":["NOPE","TCAM1","TCAM2"],"values":{"dms.phone.pre_record_s":8}}`)
	if code != http.StatusAccepted {
		t.Fatalf("code %d", code)
	}
	if s, _ := targetStatus(t, pool, id, "TCAM1"); s != statusPending {
		t.Fatalf("good camera: %s", s)
	}
	ctl.tick(ctx)
	if s, _ := targetStatus(t, pool, id, "TCAM1"); s != statusDone {
		t.Fatalf("good camera after a round: %s", s)
	}
	for device, reason := range map[string]string{"NOPE": "VSS has no device NOPE", "TCAM2": "no settings catalog for model XX-1"} {
		var got string
		_ = pool.QueryRow(ctx, `SELECT last_error FROM dashcam_control_targets WHERE job_id = $1 AND device_id = $2`, id, device).Scan(&got)
		if s, n := targetStatus(t, pool, id, device); s != statusFailed || n != 0 || got != reason {
			t.Fatalf("%s: %s after %d attempts, %q", device, s, n, got)
		}
	}
	for _, c := range fake.Commands() {
		if c.Device != "TCAM1" {
			t.Fatalf("sent to a refused camera: %+v", c)
		}
	}

	if code, _ := postJob(t, api, `{"kind":"setting_values","actor":"test:none","device_ids":["NOPE","TCAM2"],"values":{"dms.phone.pre_record_s":8}}`); code != http.StatusNotFound {
		t.Fatalf("no usable camera: code %d", code)
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM dashcam_control_jobs WHERE actor LIKE '%test:none'`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("%d jobs stored %v; want none", n, err)
	}
}

// phoneHold is a raw settings payload for the phone alert's pre-record.
func phoneHold(s string) Payload {
	return Payload{Settings: map[string]map[string]any{"DMS": {"call_alarm": map[string]any{"holdtime": s}}}}
}

// A camera's queued settings go out one job per round, oldest first; texts and
// other cameras do not wait.
func TestQueuedSettingsGoInOrder(t *testing.T) {
	ctl, fake, _, pool := controlDB(t)
	ctx := context.Background()
	seedMC30(t, fake, "TCAM1")
	seedMC30(t, fake, "TCAM2")
	queue := func(kind string, p Payload, device string) string {
		t.Helper()
		id, err := ctl.createJob(ctx, kind, p, "test:u1", []string{device}, nil, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	older := queue(KindSettings, phoneHold("8"), "TCAM1")
	newer := queue(KindSettings, phoneHold("12"), "TCAM1")
	text := queue(KindText, Payload{Content: "Istirahat"}, "TCAM1")
	other := queue(KindSettings, phoneHold("9"), "TCAM2")

	ctl.tick(ctx)
	for name, want := range map[string]struct{ job, device, status string }{
		"older":        {older, "TCAM1", statusDone},
		"newer":        {newer, "TCAM1", statusPending},
		"text":         {text, "TCAM1", statusDone},
		"other camera": {other, "TCAM2", statusDone},
	} {
		if s, _ := targetStatus(t, pool, want.job, want.device); s != want.status {
			t.Errorf("round 1, %s: %s, want %s", name, s, want.status)
		}
	}
	if v := holdtime(t, fake, "TCAM1", "call_alarm"); v != "8" {
		t.Fatalf("round 1: camera holds %v", v)
	}
	ctl.tick(ctx)
	if s, _ := targetStatus(t, pool, newer, "TCAM1"); s != statusDone || holdtime(t, fake, "TCAM1", "call_alarm") != "12" {
		t.Fatalf("round 2: newer %s, camera holds %v", s, holdtime(t, fake, "TCAM1", "call_alarm"))
	}

	// Another task is still sending the older one: the newer waits.
	older, newer = queue(KindSettings, phoneHold("8"), "TCAM1"), queue(KindSettings, phoneHold("15"), "TCAM1")
	if _, err := pool.Exec(ctx, `UPDATE dashcam_control_targets SET status = 'sending', updated_at = now() WHERE job_id = $1`, older); err != nil {
		t.Fatal(err)
	}
	ctl.tick(ctx)
	if s, _ := targetStatus(t, pool, newer, "TCAM1"); s != statusPending {
		t.Fatalf("newer went out while the older was sending: %s", s)
	}
}

// An older job the camera refuses is given up on before the newer one is sent,
// and never sent after it.
func TestRefusedOlderSettingsNeverOverwriteNewer(t *testing.T) {
	ctl, fake, _, pool := controlDB(t)
	ctx := context.Background()
	seedMC30(t, fake, "TCAM1")
	bad := Payload{Settings: map[string]map[string]any{"DMS": {"call_alarm": map[string]any{"holdtime": "8", "nope": "1"}}}}
	older, err := ctl.createJob(ctx, KindSettings, bad, "test:u1", []string{"TCAM1"}, nil, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	newer, err := ctl.createJob(ctx, KindSettings, phoneHold("12"), "test:u1", []string{"TCAM1"}, nil, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	for round := 1; round <= maxAttempts; round++ {
		ctl.tick(ctx)
		if s, n := targetStatus(t, pool, older, "TCAM1"); n != round || (s == statusFailed) != (round == maxAttempts) {
			t.Fatalf("round %d: older %s after %d attempts", round, s, n)
		}
		if s, _ := targetStatus(t, pool, newer, "TCAM1"); s != statusPending {
			t.Fatalf("round %d: newer %s; want pending", round, s)
		}
	}
	ctl.tick(ctx)
	ctl.tick(ctx)
	if s, _ := targetStatus(t, pool, newer, "TCAM1"); s != statusDone || holdtime(t, fake, "TCAM1", "call_alarm") != "12" {
		t.Fatalf("newer %s, camera holds %v", s, holdtime(t, fake, "TCAM1", "call_alarm"))
	}
	if _, n := targetStatus(t, pool, older, "TCAM1"); n != maxAttempts {
		t.Fatalf("older sent again: %d attempts", n)
	}
}

func TestExpiredOlderSettingsDoNotHoldNewer(t *testing.T) {
	ctl, fake, _, pool := controlDB(t)
	ctx := context.Background()
	seedMC30(t, fake, "TCAM1")
	older, err := ctl.createJob(ctx, KindSettings, phoneHold("8"), "test:u1", []string{"TCAM1"}, nil, -time.Second)
	if err != nil {
		t.Fatal(err)
	}
	newer, err := ctl.createJob(ctx, KindSettings, phoneHold("12"), "test:u1", []string{"TCAM1"}, nil, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	ctl.tick(ctx)
	if s, _ := targetStatus(t, pool, older, "TCAM1"); s != statusExpired {
		t.Fatalf("older %s", s)
	}
	if s, _ := targetStatus(t, pool, newer, "TCAM1"); s != statusDone {
		t.Fatalf("newer %s", s)
	}
}

// The write to try on a real camera, once one is available, before the three
// Drowsiness pre-record settings are confirmed: 8, read back, 5 put back, with
// the rest of DMS as it was.
func TestDrowsinessPreRecordRehearsal(t *testing.T) {
	ctl, fake, api, pool := controlDB(t)
	ctl.seg["DMS"] = true
	seedMC30(t, fake, "TCAM1")
	alerts := map[string]string{
		"close_eys_serious_alarm": "dms.eyes_closed_severe.pre_record_s",
		"fatigue_driving_alarm":   "dms.fatigue.pre_record_s",
		"yawn_serious_alarm":      "dms.yawning_severe.pre_record_s",
	}
	keys := strings.Join(slices.Sorted(maps.Values(alerts)), ",")
	var recorded map[string]any
	if err := json.Unmarshal(realMC30(t)["DMS"], &recorded); err != nil {
		t.Fatal(err)
	}

	for _, seconds := range []int{8, 5} {
		change := map[string]any{}
		for alert := range alerts {
			change[alert] = map[string]any{"holdtime": seconds}
			recorded[alert].(map[string]any)["holdtime"] = fmt.Sprint(seconds)
		}
		body, _ := json.Marshal(PutSettingsRequest{Actor: "test:u1", Settings: map[string]map[string]any{"DMS": change}})
		req, _ := http.NewRequest(http.MethodPut, api+"/v1/dashcams/TCAM1/settings", bytes.NewReader(body))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("write %d: code %d", seconds, resp.StatusCode)
		}

		resp, err = http.Get(api + "/v1/dashcams/TCAM1/settings/values?actor=test:u1&keys=" + keys)
		if err != nil {
			t.Fatal(err)
		}
		var got SettingValuesResponse
		_ = json.NewDecoder(resp.Body).Decode(&got)
		resp.Body.Close()
		for _, key := range alerts {
			if got.Values[key] != float64(seconds) {
				t.Errorf("%s reads %v, want %d", key, got.Values[key], seconds)
			}
		}
		// The whole segment, as text, with nothing else moved.
		for field, want := range recorded {
			have, _ := fake.Setting("TCAM1", "DMS", field)
			if h, w := fmt.Sprint(have), fmt.Sprint(want); h != w {
				t.Errorf("after %d, DMS %s = %s, want %s", seconds, field, h, w)
			}
		}
	}
	var n int
	if err := pool.QueryRow(context.Background(), `
SELECT count(*) FROM dashcam_commands WHERE device_id = 'TCAM1' AND kind = 'settings' AND outcome = 'ok'
AND before->'DMS'->'yawn_serious_alarm'->>'holdtime' IN ('5', '8')
AND result->'DMS'->'yawn_serious_alarm'->>'holdtime' <> before->'DMS'->'yawn_serious_alarm'->>'holdtime'`).Scan(&n); err != nil || n != 2 {
		t.Fatalf("log rows with before and after: %d %v", n, err)
	}
}

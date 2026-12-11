package dashcam

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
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
		WithControl(ctl, func(*http.Request) bool { return true }).Routes(r)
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

	id, err := ctl.createJob(ctx, KindText, Payload{Content: "Istirahat", Speak: true}, "test:u1", []string{"TCAM1", "TCAM2"}, time.Hour)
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
	id, err := ctl.createJob(ctx, KindText, Payload{Content: "x"}, "test:u1", []string{"TCAM1"}, time.Hour)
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
	id, err := ctl.createJob(ctx, KindVoiceIssue, Payload{VoicePackageNo: "kvtest"}, "test:u1", []string{"TCAM1"}, time.Hour)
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

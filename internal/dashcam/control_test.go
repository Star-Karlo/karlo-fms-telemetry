package dashcam

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"

	"github.com/karlo/fms/internal/vss"
	"github.com/karlo/fms/internal/vss/vsstest"
)

// controlHandler wires the control endpoints to the fake platform, without a
// database unless one is given. Control auth accepts only "Bearer svc".
func controlHandler(t *testing.T, writable ...string) (*Handler, *vsstest.Fake, http.Handler) {
	t.Helper()
	fake := vsstest.New("CAM1", "CAM2")
	srv := httptest.NewServer(fake.Handler())
	t.Cleanup(srv.Close)
	client := vss.New(vss.Config{BaseURL: srv.URL, Username: "u", Password: "p", PublicURL: "https://vss-web.karlo.id"})
	h := NewHandler(client, func(*http.Request) bool { return true }, "b", nil, nil).
		WithControl(NewControl(client, nil, ControlConfig{Writable: writable}), func(r *http.Request) (string, bool) {
			return "svc", r.Header.Get("Authorization") == "Bearer svc"
		})
	r := chi.NewRouter()
	h.Routes(r)
	return h, fake, r
}

func call(t *testing.T, r http.Handler, method, target string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var rd *bytes.Reader
	if body != nil {
		raw, _ := json.Marshal(body)
		rd = bytes.NewReader(raw)
	} else {
		rd = bytes.NewReader(nil)
	}
	req := httptest.NewRequest(method, target, rd)
	req.Header.Set("Authorization", "Bearer svc")
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	return rec
}

func TestControlNeedsServiceCredentials(t *testing.T) {
	_, _, r := controlHandler(t)
	req := httptest.NewRequest(http.MethodGet, "/v1/dashcams/CAM1/intercom?actor=a", nil)
	req.Header.Set("X-Ingest-Key", "whatever-the-read-check-accepts")
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("code = %d; the read credential must not open control", rec.Code)
	}
}

func TestReadSettingsWithoutDatabase(t *testing.T) {
	_, fake, r := controlHandler(t)
	rec := call(t, r, http.MethodGet, "/v1/dashcams/CAM1/settings?segments=JTBASE,VERSIONINFO&actor=fms:user:1", nil)
	var got SettingsResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &got)
	if rec.Code != http.StatusOK || got.Offline || len(got.Settings) != 2 {
		t.Fatalf("code %d body %s", rec.Code, rec.Body)
	}

	fake.SetOffline("CAM1", true)
	rec = call(t, r, http.MethodGet, "/v1/dashcams/CAM1/settings?segments=JTBASE&actor=fms:user:1", nil)
	_ = json.Unmarshal(rec.Body.Bytes(), &got)
	if rec.Code != http.StatusOK || !got.Offline {
		t.Fatalf("offline camera: code %d body %s", rec.Code, rec.Body)
	}

	if rec := call(t, r, http.MethodGet, "/v1/dashcams/CAM1/settings?actor=fms:user:1", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("no segments: code %d", rec.Code)
	}
	if rec := call(t, r, http.MethodGet, "/v1/dashcams/CAM1/settings?segments=JTBASE", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("no actor: code %d", rec.Code)
	}
}

func TestSettingsWriteGuards(t *testing.T) {
	_, fake, r := controlHandler(t, "SPEED")
	body := PutSettingsRequest{Actor: "fms:user:1", Settings: map[string]map[string]any{"NETWORK": {"apn": "x"}}}
	if rec := call(t, r, http.MethodPut, "/v1/dashcams/CAM1/settings", body); rec.Code != http.StatusForbidden {
		t.Fatalf("segment outside VSS_SETTINGS_WRITABLE: code %d body %s", rec.Code, rec.Body)
	}
	body.Settings = map[string]map[string]any{"SPEED": {"pulse": "3000"}}
	if rec := call(t, r, http.MethodPut, "/v1/dashcams/CAM1/settings", body); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("no database: code %d; a write must not go out unrecorded", rec.Code)
	}
	if len(fake.Commands()) != 0 {
		t.Fatalf("nothing may reach the camera: %+v", fake.Commands())
	}

	// Nothing writable by default.
	_, _, r = controlHandler(t)
	if rec := call(t, r, http.MethodPut, "/v1/dashcams/CAM1/settings", body); rec.Code != http.StatusForbidden {
		t.Fatalf("empty VSS_SETTINGS_WRITABLE: code %d", rec.Code)
	}
}

// Segments that can cut a camera off from VSS are refused even with "*", in
// any letter case, and as a queued job too.
func TestNeverWritableSegments(t *testing.T) {
	_, fake, r := controlHandler(t, "*", "SERVER")
	for _, seg := range []string{"SERVER", "DIALUP", "JTBASE", "UPGRADE", "WIFI", "POWER", "server", " Dialup "} {
		body := PutSettingsRequest{Actor: "fms:user:1", Settings: map[string]map[string]any{seg: {"x": "1"}}}
		if rec := call(t, r, http.MethodPut, "/v1/dashcams/CAM1/settings", body); rec.Code != http.StatusForbidden {
			t.Errorf("%q: code %d; want 403", seg, rec.Code)
		}
		job := ControlJobRequest{Actor: "fms:user:1", Kind: KindSettings, DeviceIDs: []string{"CAM1"}, Payload: Payload{Settings: map[string]map[string]any{seg: {"x": "1"}}}}
		if rec := call(t, r, http.MethodPost, "/v1/dashcams/control-jobs", job); rec.Code != http.StatusForbidden {
			t.Errorf("%q as a job: code %d; want 403", seg, rec.Code)
		}
	}
	if len(fake.Commands()) != 0 {
		t.Fatalf("nothing may reach the camera: %+v", fake.Commands())
	}
}

func TestTextAndJobValidation(t *testing.T) {
	_, _, r := controlHandler(t, "*")
	long := strings.Repeat("a", maxTextRunes+1)
	if rec := call(t, r, http.MethodPost, "/v1/dashcams/CAM1/text", TextRequest{Actor: "a", Content: long}); rec.Code != http.StatusBadRequest {
		t.Fatalf("long text: code %d", rec.Code)
	}
	if rec := call(t, r, http.MethodPost, "/v1/dashcams/CAM1/text", TextRequest{Actor: "a", Content: "  "}); rec.Code != http.StatusBadRequest {
		t.Fatalf("empty text: code %d", rec.Code)
	}
	for name, req := range map[string]ControlJobRequest{
		"unknown kind":    {Kind: "restart", Actor: "a", DeviceIDs: []string{"CAM1"}},
		"no cameras":      {Kind: KindText, Actor: "a", Payload: Payload{Content: "hi"}},
		"no package":      {Kind: KindVoiceIssue, Actor: "a", DeviceIDs: []string{"CAM1"}},
		"no pcm":          {Kind: KindVoicePlay, Actor: "a", DeviceIDs: []string{"CAM1"}},
		"no actor":        {Kind: KindText, DeviceIDs: []string{"CAM1"}, Payload: Payload{Content: "hi"}},
		"empty settings":  {Kind: KindSettings, Actor: "a", DeviceIDs: []string{"CAM1"}},
		"blank device id": {Kind: KindText, Actor: "a", DeviceIDs: []string{" "}, Payload: Payload{Content: "hi"}},
	} {
		if rec := call(t, r, http.MethodPost, "/v1/dashcams/control-jobs", req); rec.Code != http.StatusBadRequest {
			t.Errorf("%s: code %d body %s", name, rec.Code, rec.Body)
		}
	}
}

func TestIntercomAndListenLinks(t *testing.T) {
	_, _, r := controlHandler(t)
	rec := call(t, r, http.MethodGet, "/v1/dashcams/CAM1/intercom?actor=fms:user:1", nil)
	var link linkResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &link)
	if rec.Code != http.StatusOK || !strings.HasPrefix(link.URL, "https://vss-web.karlo.id/vss/apiPage/dialog.html?") {
		t.Fatalf("intercom: code %d body %s", rec.Code, rec.Body)
	}
	rec = call(t, r, http.MethodGet, "/v1/dashcams/CAM1/listen?channel=2&actor=fms:user:1", nil)
	_ = json.Unmarshal(rec.Body.Bytes(), &link)
	if rec.Code != http.StatusOK || !strings.Contains(link.URL, "RealListen.html") || !strings.Contains(link.URL, "chs=2") {
		t.Fatalf("listen: code %d body %s", rec.Code, rec.Body)
	}
}

func TestVoiceReportNeedsTheSecret(t *testing.T) {
	_, _, r := controlHandler(t)
	// No secret configured: the route answers 404 to everyone.
	req := httptest.NewRequest(http.MethodPost, voiceReportPath+"guess", strings.NewReader(`{"sessionID":"s"}`))
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("code %d", rec.Code)
	}
}

func TestVoiceReportURL(t *testing.T) {
	const base = "https://fms-tracking.karlo.id"
	client := vss.New(vss.Config{})
	// As long as the secret scripts/set-vss-control.sh creates.
	ctl := NewControl(client, nil, ControlConfig{CallbackBase: base, CallbackSecret: strings.Repeat("a", 22)})
	url := ctl.callbackURL()
	if len(url) > 64 {
		t.Fatalf("%d characters; VSS refuses a voice package with a long report URL", len(url))
	}
	r := chi.NewRouter()
	NewHandler(client, func(*http.Request) bool { return true }, "b", nil, nil).
		WithControl(ctl, func(*http.Request) (string, bool) { return "test", true }).Routes(r)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, strings.TrimPrefix(url, base), strings.NewReader(`{"sessionID":"s"}`)))
	if rec.Code != http.StatusServiceUnavailable { // past the secret, stopped by the missing database
		t.Fatalf("code %d body %s", rec.Code, rec.Body)
	}
}

func TestControlRoutesOffByDefault(t *testing.T) {
	h := NewHandler(vss.New(vss.Config{}), func(*http.Request) bool { return true }, "b", nil, nil)
	r := chi.NewRouter()
	h.Routes(r)
	req := httptest.NewRequest(http.MethodGet, "/v1/dashcams/CAM1/intercom?actor=a", nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound && rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("code %d; control must not be mounted without WithControl", rec.Code)
	}
}

func TestMergeSettingsSendsWholeSegments(t *testing.T) {
	before := map[string]json.RawMessage{"JTBASE": json.RawMessage(`{"gpsinterval1":"30","ttsControl":"0"}`)}
	got, err := mergeSettings(before, map[string]map[string]any{"JTBASE": {"gpsinterval1": "10"}})
	if err != nil {
		t.Fatal(err)
	}
	if got["JTBASE"]["gpsinterval1"] != "10" || got["JTBASE"]["ttsControl"] != "0" {
		t.Fatalf("merged = %v; want the change plus every untouched field", got)
	}
	if _, err := mergeSettings(before, map[string]map[string]any{"UNKNOWN": {"x": "1"}}); err == nil {
		t.Fatal("a segment the camera returned nothing for must be refused")
	}
}

// The DMS segment as an MC30-01 reported it on 2026-12-11, cut down.
const dmsBefore = `{"chn":"2","smoke_alarm":{"delay":"300","enable":"1","limit":"20","AlmTrigerHoldTime":"3.0","linkBuzzer":"0"},` +
	`"close_eys_alarm":{"delay":"10","enable":"1","limit":"20"}}`

func TestMergeSettingsKeepsTheRestOfAGroup(t *testing.T) {
	before := map[string]json.RawMessage{"DMS": json.RawMessage(dmsBefore)}
	// As a JSON body decodes: numbers arrive as float64.
	got, err := mergeSettings(before, map[string]map[string]any{"DMS": {
		"smoke_alarm": map[string]any{"delay": float64(120), "AlmTrigerHoldTime": 2.5, "linkBuzzer": "1"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	smoke := got["DMS"]["smoke_alarm"].(map[string]any)
	want := map[string]any{"delay": "120", "enable": "1", "limit": "20", "AlmTrigerHoldTime": "2.5", "linkBuzzer": "1"}
	for k, v := range want {
		if smoke[k] != v {
			t.Errorf("smoke_alarm.%s = %v, want %v", k, smoke[k], v)
		}
	}
	if len(smoke) != len(want) {
		t.Errorf("smoke_alarm = %v; want exactly %v", smoke, want)
	}
	eyes := got["DMS"]["close_eys_alarm"].(map[string]any)
	if eyes["delay"] != "10" || got["DMS"]["chn"] != "2" {
		t.Errorf("untouched parts changed: chn=%v close_eys_alarm=%v", got["DMS"]["chn"], eyes)
	}
}

func TestMergeSettingsRefusesWhatTheCameraDoesNotHave(t *testing.T) {
	cases := map[string]map[string]any{
		"misspelt group":       {"close_eyes_alarm": map[string]any{"delay": "10"}},
		"misspelt field":       {"smoke_alarm": map[string]any{"dealy": "10"}},
		"value over a group":   {"smoke_alarm": "0"},
		"group over a value":   {"chn": map[string]any{"x": "1"}},
		"true/false for a 0/1": {"smoke_alarm": map[string]any{"enable": false}},
	}
	for name, change := range cases {
		before := map[string]json.RawMessage{"DMS": json.RawMessage(dmsBefore)}
		if _, err := mergeSettings(before, map[string]map[string]any{"DMS": change}); err == nil {
			t.Errorf("%s: accepted; want refused", name)
		}
	}
}

// A job by Karlo key is checked before it is queued, as PUT /settings/values is.
func TestSettingValuesJobIsChecked(t *testing.T) {
	h, fake, r := controlHandler(t) // VSS_SETTINGS_WRITABLE empty
	// A second model that keeps the same setting in another field.
	register(&Catalog{Model: "TEST-2", Entries: []CatalogEntry{{Key: "dms.phone.pre_record_s", Group: "dms.phone", Segment: "DMS",
		Path: "phone.pre", Type: TypeInt, Min: ptr(0), Max: ptr(30), Confirmed: true}}})
	t.Cleanup(func() { delete(catalogs, "TEST-2") })
	fake.Devices = append(fake.Devices, "CAM3", "CAM4")
	fake.DeviceTypes = map[string]string{"CAM3": "TEST-2", "CAM4": "XX-1"}

	phone := map[string]any{"dms.phone.pre_record_s": 8}
	for name, tc := range map[string]struct {
		devices []string
		values  map[string]any
		code    int
	}{
		// 503: the checks passed, and there is no database to queue it in.
		"good":              {[]string{"CAM1", "CAM2"}, phone, http.StatusServiceUnavailable},
		"beside a bad one":  {[]string{"NOPE", "CAM4", "CAM1"}, phone, http.StatusServiceUnavailable},
		"unknown key":       {[]string{"CAM1"}, map[string]any{"dms.phon.pre_record_s": 8}, http.StatusForbidden},
		"not proven yet":    {[]string{"CAM1"}, map[string]any{"dms.fatigue.pre_record_s": 8}, http.StatusForbidden},
		"out of range":      {[]string{"CAM1"}, map[string]any{"dms.phone.pre_record_s": 31}, http.StatusBadRequest},
		"no values":         {[]string{"CAM1"}, nil, http.StatusBadRequest},
		"no cameras":        {nil, phone, http.StatusBadRequest},
		"two models":        {[]string{"CAM1", "CAM3"}, phone, http.StatusBadRequest},
		"no usable cameras": {[]string{"NOPE", "CAM4"}, phone, http.StatusNotFound},
	} {
		rec := call(t, r, http.MethodPost, "/v1/dashcams/control-jobs",
			ControlJobRequest{Kind: KindSettingValues, Actor: "a", DeviceIDs: tc.devices, Values: tc.values})
		if rec.Code != tc.code {
			t.Errorf("%s: code %d body %s, want %d", name, rec.Code, rec.Body, tc.code)
		}
	}
	raw := ControlJobRequest{Kind: KindSettings, Actor: "a", DeviceIDs: []string{"CAM1"},
		Payload: Payload{Settings: map[string]map[string]any{"DMS": {"call_alarm": map[string]any{"holdtime": "8"}}}}}
	if rec := call(t, r, http.MethodPost, "/v1/dashcams/control-jobs", raw); rec.Code != http.StatusForbidden {
		t.Errorf("raw settings outside VSS_SETTINGS_WRITABLE: code %d", rec.Code)
	}

	down := httptest.NewServer(http.NotFoundHandler())
	down.Close()
	h.vss = vss.New(vss.Config{BaseURL: down.URL, Username: "u", Password: "p"})
	if rec := call(t, r, http.MethodPost, "/v1/dashcams/control-jobs",
		ControlJobRequest{Kind: KindSettingValues, Actor: "a", DeviceIDs: []string{"CAM1"}, Values: phone}); rec.Code != http.StatusBadGateway {
		t.Errorf("VSS down: code %d", rec.Code)
	}
}

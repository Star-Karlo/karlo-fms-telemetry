package dashcam

import (
	"archive/tar"
	"bytes"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// voiceTar builds a .tar with the given files.
func voiceTar(t *testing.T, files ...string) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, name := range files {
		body := []byte("pcm-" + name)
		if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(body)), Typeflag: tar.TypeReg}); err != nil {
			t.Fatal(err)
		}
		_, _ = tw.Write(body)
	}
	_ = tw.Close()
	return buf.Bytes()
}

func uploadPackage(t *testing.T, r http.Handler, fileName string, body []byte, fields map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	for k, v := range fields {
		_ = mw.WriteField(k, v)
	}
	fw, _ := mw.CreateFormFile("file", fileName)
	_, _ = fw.Write(body)
	_ = mw.Close()
	req := httptest.NewRequest(http.MethodPost, "/v1/dashcams/alert-voice-packages", &buf)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("Authorization", "Bearer svc")
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	return rec
}

func TestAlertVoiceUploadStoresCustomVoiceTar(t *testing.T) {
	_, fake, r := controlHandler(t)
	rec := uploadPackage(t, r, "karlo-bahasa.tar", voiceTar(t, "call.pcm", "smoke.pcm"),
		map[string]string{"name": "Karlo Bahasa v1", "actor": "fms:user:1"})
	if rec.Code != http.StatusCreated {
		t.Fatalf("code %d: %s", rec.Code, rec.Body)
	}
	var got AlertVoiceUploaded
	_ = json.Unmarshal(rec.Body.Bytes(), &got)
	if got.ID == "" || got.Name != "Karlo Bahasa v1" || got.FileName != "CustomVoice.tar" || len(got.Files) != 2 || got.Files[1].Name != "smoke.pcm" {
		t.Fatalf("got %+v", got)
	}
	pkgs := fake.Packages()
	if len(pkgs) != 1 || pkgs[0].FileName != "CustomVoice.tar" || pkgs[0].Name != "Karlo Bahasa v1" {
		t.Fatalf("VSS holds %+v; want one CustomVoice.tar", pkgs)
	}
	// The same name again is refused, and nothing more is stored.
	rec = uploadPackage(t, r, "again.tar", voiceTar(t, "call.pcm"), map[string]string{"name": "Karlo Bahasa v1", "actor": "fms:user:1"})
	if rec.Code != http.StatusConflict || len(fake.Packages()) != 1 {
		t.Fatalf("duplicate name: code %d, %d packages", rec.Code, len(fake.Packages()))
	}
	// Listed back.
	rec = call(t, r, http.MethodGet, "/v1/dashcams/alert-voice-packages", nil)
	var list []AlertVoicePackage
	_ = json.Unmarshal(rec.Body.Bytes(), &list)
	if rec.Code != http.StatusOK || len(list) != 1 || list[0].ID != got.ID {
		t.Fatalf("list: code %d %+v", rec.Code, list)
	}
	// Deleted.
	rec = call(t, r, http.MethodDelete, "/v1/dashcams/alert-voice-packages/"+got.ID+"?actor=fms:user:1", nil)
	if rec.Code != http.StatusNoContent || len(fake.Packages()) != 0 {
		t.Fatalf("delete: code %d, %d packages left", rec.Code, len(fake.Packages()))
	}
}

func TestAlertVoiceUploadChecksTheTar(t *testing.T) {
	_, fake, r := controlHandler(t)
	ok := map[string]string{"name": "n", "actor": "fms:user:1"}
	for name, tc := range map[string]struct {
		file   string
		body   []byte
		fields map[string]string
	}{
		"not a tar":     {"x.tar", []byte(strings.Repeat("not a tar ", 100)), ok},
		"empty tar":     {"x.tar", voiceTar(t), ok},
		"wrong ext":     {"x.zip", voiceTar(t, "a.pcm"), ok},
		"no actor":      {"x.tar", voiceTar(t, "a.pcm"), map[string]string{"name": "n"}},
		"no name":       {"x.tar", voiceTar(t, "a.pcm"), map[string]string{"actor": "fms:user:1"}},
		"name too long": {"x.tar", voiceTar(t, "a.pcm"), map[string]string{"name": strings.Repeat("n", 129), "actor": "a"}},
	} {
		if rec := uploadPackage(t, r, tc.file, tc.body, tc.fields); rec.Code != http.StatusBadRequest {
			t.Errorf("%s: code %d; want 400 (%s)", name, rec.Code, rec.Body)
		}
	}
	if n := len(fake.Packages()); n != 0 {
		t.Fatalf("%d packages stored from bad uploads", n)
	}
}

func TestAlertVoiceDeliveryChecks(t *testing.T) {
	_, fake, r := controlHandler(t)
	rec := uploadPackage(t, r, "v.tar", voiceTar(t, "call.pcm"), map[string]string{"name": "v1", "actor": "fms:user:1"})
	var pkg AlertVoiceUploaded
	_ = json.Unmarshal(rec.Body.Bytes(), &pkg)
	target := "/v1/dashcams/alert-voice-packages/" + pkg.ID + "/deliveries"
	for name, body := range map[string]any{
		"no actor":       map[string]any{"device_ids": []string{"CAM1"}},
		"no cameras":     map[string]any{"actor": "a", "device_ids": []string{" "}},
		"too long":       map[string]any{"actor": "a", "device_ids": []string{"CAM1"}, "expires_in_hours": 721},
		"too many tries": map[string]any{"actor": "a", "device_ids": []string{"CAM1"}, "retries": 11},
	} {
		if rec := call(t, r, http.MethodPost, target, body); rec.Code != http.StatusBadRequest {
			t.Errorf("%s: code %d; want 400", name, rec.Code)
		}
	}
	// A valid request with no database is refused: nothing goes out unrecorded.
	rec = call(t, r, http.MethodPost, target, map[string]any{"actor": "a", "device_ids": []string{"CAM1"}})
	if rec.Code != http.StatusServiceUnavailable || len(fake.Tasks()) != 0 {
		t.Fatalf("no database: code %d, %d tasks", rec.Code, len(fake.Tasks()))
	}
}

func TestAlertVoiceNeedsServiceCredentials(t *testing.T) {
	_, _, r := controlHandler(t)
	req := httptest.NewRequest(http.MethodGet, "/v1/dashcams/alert-voice-packages", nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("code %d; want 401", rec.Code)
	}
}

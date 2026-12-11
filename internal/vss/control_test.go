package vss

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/karlo/fms/internal/vss/vsstest"
)

func controlClient(t *testing.T) (*Client, *vsstest.Fake) {
	t.Helper()
	fake := vsstest.New("CAM1")
	srv := httptest.NewServer(fake.Handler())
	t.Cleanup(srv.Close)
	return New(Config{BaseURL: srv.URL, Username: "u", Password: "p", PublicURL: "https://vss-web.karlo.id"}), fake
}

func TestSettingsReadWrite(t *testing.T) {
	c, fake := controlClient(t)
	ctx := context.Background()

	got, err := c.GetSettings(ctx, "CAM1", []string{"JTBASE"})
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	var seg map[string]any
	_ = json.Unmarshal(got["JTBASE"], &seg)
	if seg["gpsinterval1"] != "30" {
		t.Fatalf("JTBASE = %s", got["JTBASE"])
	}

	after, err := c.SetSettings(ctx, "CAM1", map[string]map[string]any{"JTBASE": {"gpsinterval1": "10"}})
	if err != nil {
		t.Fatalf("set: %v", err)
	}
	_ = json.Unmarshal(after["JTBASE"], &seg)
	if seg["gpsinterval1"] != "10" || seg["ttsControl"] != "0" {
		t.Fatalf("after = %s; want the changed field and the untouched one", after["JTBASE"])
	}
	if v, _ := fake.Setting("CAM1", "JTBASE", "gpsinterval1"); v != "10" {
		t.Fatalf("camera holds %v", v)
	}
}

func TestCommandToOfflineCameraIsOffline(t *testing.T) {
	c, fake := controlClient(t)
	fake.SetOffline("CAM1", true)
	err := c.SendText(context.Background(), "CAM1", "halo", true)
	var ae *APIError
	if !errors.As(err, &ae) || !ae.Offline() {
		t.Fatalf("err = %v; want an offline APIError", err)
	}
}

func TestSendTextSpeakAndDisplay(t *testing.T) {
	c, fake := controlClient(t)
	ctx := context.Background()
	if err := c.SendText(ctx, "CAM1", "Istirahat dulu", true); err != nil {
		t.Fatal(err)
	}
	if err := c.SendText(ctx, "CAM1", "Lapor ke pool", false); err != nil {
		t.Fatal(err)
	}
	cmds := fake.Commands()
	if len(cmds) != 2 || cmds[0].Detail != "2:Istirahat dulu" || cmds[1].Detail != "1:Lapor ke pool" {
		t.Fatalf("commands = %+v", cmds)
	}
}

func TestIntercomAndListenURLs(t *testing.T) {
	c, _ := controlClient(t)
	ctx := context.Background()

	ic, err := c.IntercomURL(ctx, "CAM1")
	if err != nil {
		t.Fatal(err)
	}
	u, _ := url.Parse(ic)
	if u.Scheme != "https" || u.Host != "vss-web.karlo.id:36301" || u.Path != "/vss/apiPage/dialog.html" {
		t.Fatalf("intercom URL = %s", ic)
	}
	if q := u.Query(); q.Get("deviceId") != "CAM1" || q.Get("serverIp") != "vss-web.karlo.id" || q.Get("token") == "" {
		t.Fatalf("intercom query = %v", q)
	}

	ls, err := c.ListenURL(ctx, "CAM1", 2)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(ls, "https://vss-web.karlo.id/vss/apiPage/RealListen.html?") || !strings.Contains(ls, "chs=2") {
		t.Fatalf("listen URL = %s", ls)
	}
}

func TestVoiceFileLifecycle(t *testing.T) {
	c, fake := controlClient(t)
	ctx := context.Background()
	if err := c.AddVoiceFile(ctx, "kv1", "safety", "", "safety.tar", []byte("tar-bytes")); err != nil {
		t.Fatalf("add: %v", err)
	}
	files, err := c.ListVoiceFiles(ctx)
	if err != nil || len(files) != 1 || files[0].PackageNo != "kv1" {
		t.Fatalf("list = %+v, %v", files, err)
	}
	if err := c.IssueVoiceFile(ctx, "kv1", "CAM1", "s1"); err != nil {
		t.Fatalf("issue: %v", err)
	}
	if err := c.OpenVoice(ctx, "3", "CAM1"); err != nil {
		t.Fatalf("open: %v", err)
	}
	if err := c.DeleteVoiceFile(ctx, "kv1"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	cmds := fake.Commands()
	if len(cmds) != 2 || cmds[0].Kind != "voice_issue" || cmds[1].Kind != "voice_play" {
		t.Fatalf("commands = %+v", cmds)
	}
}

func TestParseVoiceReport(t *testing.T) {
	r, err := ParseVoiceReport([]byte(`{"sessionID ":"s9","deviceNo ":null,"status":"0","errCode":0}`))
	if err != nil || r.SessionID != "s9" || r.Started || r.ErrCode != 0 || r.DeviceNo != "" {
		t.Fatalf("report = %+v, %v", r, err)
	}
	r, _ = ParseVoiceReport([]byte(`{"sessionID":"s9","status":1,"errCode":0}`))
	if !r.Started {
		t.Fatal("status 1 must read as started")
	}
	if _, err := ParseVoiceReport([]byte(`{"status":0}`)); err == nil {
		t.Fatal("a report without a session must be refused")
	}
}

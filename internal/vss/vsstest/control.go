package vsstest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
)

// Command is one command a camera received through the fake.
type Command struct {
	Device string
	Kind   string // settings | text | voice_issue | voice_play
	Detail string // segment names, the text, the package or PCM number
}

// SetOffline marks a camera offline (VSS 10043 on every command) or back online.
func (f *Fake) SetOffline(device string, off bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.offline[device] = off
}

// Commands lists the commands received so far, in order.
func (f *Fake) Commands() []Command {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Command(nil), f.commands...)
}

// SetSegment replaces one settings segment of a camera, as the camera would
// report it.
func (f *Fake) SetSegment(device, name string, seg map[string]any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.segment(device, name)
	f.settings[device][name] = seg
}

// Setting returns one stored field of a camera's settings.
func (f *Fake) Setting(device, segment, field string) (any, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.settings[device][segment][field]
	return v, ok
}

func (f *Fake) accessMode(device string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.offline[device] {
		return 0
	}
	return 5
}

// reachable answers 10043 for an offline or unknown camera.
func (f *Fake) reachable(w http.ResponseWriter, device string) bool {
	if !slices.Contains(f.Devices, device) || f.accessMode(device) == 0 {
		env(w, 10043, "device offline", nil)
		return false
	}
	return true
}

func (f *Fake) record(c Command) {
	f.mu.Lock()
	f.commands = append(f.commands, c)
	f.mu.Unlock()
}

// segment returns a camera's segment, seeding the two the PDF shows and a
// cut-down SPEED as an MC30-01 reports it.
// Caller holds f.mu.
func (f *Fake) segment(device, name string) map[string]any {
	if f.settings[device] == nil {
		f.settings[device] = map[string]map[string]any{
			"VERSIONINFO": {"app": "T23110101.1550", "hardware": "81"},
			"JTBASE":      {"gpsinterval1": "30", "ttsControl": "0"},
			"SPEED":       {"unit": "0", "pulse": "3600", "harshbraking": map[string]any{"enable": "1", "limit": "10"}},
		}
	}
	seg := f.settings[device][name]
	if seg == nil {
		seg = map[string]any{}
		f.settings[device][name] = seg
	}
	return seg
}

func (f *Fake) controlRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/vss/vehicle/getVehicleSetting.action", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Device string                     `json:"deviceID"`
			Para   map[string]json.RawMessage `json:"settingPara"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if !f.reachable(w, body.Device) {
			return
		}
		out := map[string]map[string]any{}
		f.mu.Lock()
		for name := range body.Para {
			seg := map[string]any{}
			for k, v := range f.segment(body.Device, name) {
				seg[k] = v
			}
			out[name] = seg
		}
		f.mu.Unlock()
		env(w, 10000, "succeed", out)
	})
	mux.HandleFunc("/vss/vehicle/apiVehicleSetting.action", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Device string                    `json:"deviceID"`
			Para   map[string]map[string]any `json:"settingPara"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if !f.reachable(w, body.Device) {
			return
		}
		out := map[string]map[string]any{}
		names := ""
		f.mu.Lock()
		for name, fields := range body.Para {
			seg := f.segment(body.Device, name)
			for k, v := range fields {
				seg[k] = v
			}
			cp := map[string]any{}
			for k, v := range seg {
				cp[k] = v
			}
			out[name] = cp
			names += name + " "
		}
		f.mu.Unlock()
		f.record(Command{Device: body.Device, Kind: "settings", Detail: names})
		env(w, 10000, "succeed", out)
	})
	mux.HandleFunc("/vss/vehicle/apiVehicleCommonControl.action", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Device  string            `json:"deviceID"`
			Action  int               `json:"action"`
			Payload map[string]string `json:"payload"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if !f.reachable(w, body.Device) {
			return
		}
		if body.Action != 10 {
			env(w, 10003, "fake: only action 10 (text) is served", nil)
			return
		}
		f.record(Command{Device: body.Device, Kind: "text", Detail: body.Payload["type"] + ":" + body.Payload["content"]})
		env(w, 10000, "Success", nil)
	})
	mux.HandleFunc("/vss/voice/addVoiceFile.action", func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseMultipartForm(8 << 20); err != nil {
			env(w, 10003, "bad upload", nil)
			return
		}
		if _, _, err := r.FormFile("voiceFile"); err != nil {
			env(w, 10003, "no voiceFile", nil)
			return
		}
		f.mu.Lock()
		f.voice[r.FormValue("voicePackageNo")] = r.FormValue("issueCallbackUrl")
		f.mu.Unlock()
		env(w, 10000, "success", nil)
	})
	mux.HandleFunc("/vss/voice/getVoiceFile.action", func(w http.ResponseWriter, _ *http.Request) {
		f.mu.Lock()
		list := []map[string]any{}
		for no := range f.voice {
			list = append(list, map[string]any{"voicePackageNo": no, "voicePackageName": no})
		}
		f.mu.Unlock()
		env(w, 10000, "success", list)
	})
	mux.HandleFunc("/vss/voice/deleteVoiceFile.action", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			No string `json:"voicePackageNo"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.mu.Lock()
		delete(f.voice, body.No)
		f.mu.Unlock()
		env(w, 10000, "success", nil)
	})
	mux.HandleFunc("/vss/voice/issueVoiceFile.action", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			No      string `json:"voicePackageNo"`
			Device  string `json:"deviceId"`
			Session string `json:"sessionId"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if !f.reachable(w, body.Device) {
			return
		}
		f.mu.Lock()
		cb, ok := f.voice[body.No]
		f.mu.Unlock()
		if !ok {
			env(w, 10003, "no such voice package", nil)
			return
		}
		f.record(Command{Device: body.Device, Kind: "voice_issue", Detail: body.No})
		env(w, 10000, "success", nil)
		// The delivery report, with the PDF's stray-space keys.
		if cb != "" {
			go func() {
				rep := fmt.Sprintf(`{"sessionID ":%q,"deviceNo ":%q,"status":0,"errCode":0}`, body.Session, body.Device)
				resp, err := http.Post(cb, "application/json", bytes.NewBufferString(rep))
				if err == nil {
					resp.Body.Close()
				}
			}()
		}
	})
	mux.HandleFunc("/vss/voice/openVoice.action", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			PCM    string `json:"pcmNo"`
			Device string `json:"deviceId"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if !f.reachable(w, body.Device) {
			return
		}
		f.record(Command{Device: body.Device, Kind: "voice_play", Detail: body.PCM})
		env(w, 10000, "success", nil)
	})
}

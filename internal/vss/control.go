package vss

// Commands TO the cameras: device settings, text, voice files, and the
// listen/intercom pages. Everything else in this package only reads.
//
// Every call here reaches a camera through VSS, so the camera must be online:
// VSS answers 10043 (APIError.Offline) otherwise. Queuing for offline cameras
// is the caller's job (internal/dashcam's control jobs).
//
// API references are to the "VSS Web API V2.2.0R2" PDF.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/url"
	"strconv"
	"strings"
)

// settingsLang is sent with the settings calls; it only picks the language of
// VSS's messages, not of the values.
const settingsLang = "en_US"

// GetSettings reads whole settings segments from a camera (§3.19.1). Segment
// names ("VERSIONINFO", "JTBASE", ...) come from Howen's "Device Parameter
// Description Document"; VSS has no call that lists them. The result maps each
// segment to its fields as the camera reported them.
func (c *Client) GetSettings(ctx context.Context, deviceID string, segments []string) (map[string]json.RawMessage, error) {
	para := make(map[string]string, len(segments))
	for _, s := range segments {
		para[s] = "" // empty = every field of the segment
	}
	raw, err := c.post(ctx, "/vss/vehicle/getVehicleSetting.action", map[string]any{
		"deviceID": deviceID, "settingPara": para, "lang": settingsLang,
	})
	if err != nil {
		return nil, err
	}
	return decodeSegments(raw)
}

// SetSettings writes fields of one or more segments (§3.19.2). Only the fields
// given are sent. The result is what the camera reports AFTER the write, which
// is the confirmation that it took.
func (c *Client) SetSettings(ctx context.Context, deviceID string, settings map[string]map[string]any) (map[string]json.RawMessage, error) {
	raw, err := c.post(ctx, "/vss/vehicle/apiVehicleSetting.action", map[string]any{
		"deviceID": deviceID, "settingPara": settings, "lang": settingsLang,
	})
	if err != nil {
		return nil, err
	}
	return decodeSegments(raw)
}

func decodeSegments(raw json.RawMessage) (map[string]json.RawMessage, error) {
	out := map[string]json.RawMessage{}
	if len(raw) == 0 || string(raw) == "null" {
		return out, nil
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("vss settings: decode: %w", err)
	}
	return out, nil
}

// SendText sends a text to a camera (§3.14, action 10). speak=false shows it on
// the camera's screen (type 1); speak=true has the camera read it aloud
// (type 2, "broadcast text").
//
// Through apiVehicleCommonControl, not apiVehicleControl: §3.13 documents the
// text as form-style "payload[type]" keys, §3.14 as a JSON payload object,
// which is what this client sends everywhere else.
func (c *Client) SendText(ctx context.Context, deviceID, content string, speak bool) error {
	typ := "1"
	if speak {
		typ = "2"
	}
	_, err := c.post(ctx, "/vss/vehicle/apiVehicleCommonControl.action", map[string]any{
		"deviceID": deviceID, "action": 10,
		"payload": map[string]string{"type": typ, "content": content},
	})
	return err
}

// ListenURL builds the listen-only page for one camera channel (§5.2). Like
// LiveURL, the token travels in the URL: mint per use, never store.
func (c *Client) ListenURL(ctx context.Context, deviceID string, channel int) (string, error) {
	tok, err := c.playerToken(ctx)
	if err != nil {
		return "", err
	}
	if channel < 1 {
		channel = 1
	}
	q := url.Values{}
	q.Set("token", tok)
	q.Set("deviceId", deviceID)
	q.Set("chs", strconv.Itoa(channel))
	return c.publicBase() + "/vss/apiPage/RealListen.html?" + q.Encode(), nil
}

// intercomPort is where VSS serves the intercom page and its audio socket.
const intercomPort = "36301"

// IntercomURL builds the two-way voice page for one camera (§5.3). It works
// only over https on port 36301 of the public host, whatever port the video
// pages use, and the browser needs a valid certificate there (the NLB on
// vss-web.karlo.id provides it). serverIp is the same public host name.
//
// The token is the player account's when one is configured: that VSS user
// then needs the intercom right, or the page opens and stays silent.
func (c *Client) IntercomURL(ctx context.Context, deviceID string) (string, error) {
	tok, err := c.playerToken(ctx)
	if err != nil {
		return "", err
	}
	u, err := url.Parse(c.publicBase())
	if err != nil || u.Hostname() == "" {
		return "", fmt.Errorf("vss: public URL %q has no host", c.publicBase())
	}
	host := u.Hostname()
	q := url.Values{}
	q.Set("token", tok)
	q.Set("deviceId", deviceID)
	q.Set("serverIp", host)
	page := url.URL{Scheme: "https", Host: net.JoinHostPort(host, intercomPort), Path: "/vss/apiPage/dialog.html", RawQuery: q.Encode()}
	return page.String(), nil
}

// VoiceFile is one voice package stored on VSS (§3.21.4).
type VoiceFile struct {
	PackageNo   string `json:"voicePackageNo"`
	PackageName string `json:"voicePackageName"`
	FileName    string `json:"voiceFileName"`
	Size        int64  `json:"voicePackageSize"`
	CreatedBy   string `json:"createUsername"`
	CreatedAt   string `json:"createTime"`
	UpdatedAt   string `json:"updateTime"`
}

// AddVoiceFile uploads a voice package (§3.21.1): a .tar of PCM files the
// cameras can later be told to play. packageNo is ours to choose and must be
// unique. VSS reports each later delivery to a camera at callbackURL.
func (c *Client) AddVoiceFile(ctx context.Context, packageNo, packageName, callbackURL, fileName string, file []byte) error {
	_, err := c.authed(ctx, func(tok string) (json.RawMessage, error) {
		var buf bytes.Buffer
		mw := multipart.NewWriter(&buf)
		for k, v := range map[string]string{
			"token": tok, "lang": settingsLang, "issueCallbackUrl": callbackURL,
			"voicePackageName": packageName, "voicePackageNo": packageNo,
		} {
			if err := mw.WriteField(k, v); err != nil {
				return nil, err
			}
		}
		fw, err := mw.CreateFormFile("voiceFile", fileName)
		if err != nil {
			return nil, err
		}
		if _, err := io.Copy(fw, bytes.NewReader(file)); err != nil {
			return nil, err
		}
		if err := mw.Close(); err != nil {
			return nil, err
		}
		return c.postBody(ctx, "/vss/voice/addVoiceFile.action", buf.Bytes(), mw.FormDataContentType())
	})
	return err
}

// DeleteVoiceFile removes a voice package from VSS (§3.21.2).
func (c *Client) DeleteVoiceFile(ctx context.Context, packageNo string) error {
	_, err := c.post(ctx, "/vss/voice/deleteVoiceFile.action", map[string]any{"voicePackageNo": packageNo})
	return err
}

// ListVoiceFiles lists the voice packages on VSS (§3.21.4).
func (c *Client) ListVoiceFiles(ctx context.Context) ([]VoiceFile, error) {
	raw, err := c.post(ctx, "/vss/voice/getVoiceFile.action", map[string]any{})
	if err != nil {
		return nil, err
	}
	out := []VoiceFile{}
	if len(raw) == 0 || string(raw) == "null" {
		return out, nil
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("vss voice files: decode: %w", err)
	}
	return out, nil
}

// IssueVoiceFile sends a stored voice package to one camera (§3.21.5).
// sessionID is ours, unique per delivery; VSS echoes it in the delivery report
// it posts to the package's callback URL (see VoiceReport).
func (c *Client) IssueVoiceFile(ctx context.Context, packageNo, deviceID, sessionID string) error {
	_, err := c.post(ctx, "/vss/voice/issueVoiceFile.action", map[string]any{
		"voicePackageNo": packageNo, "deviceId": deviceID, "sessionId": sessionID,
	})
	return err
}

// OpenVoice tells a camera to play a PCM file it already holds (§3.21.7).
func (c *Client) OpenVoice(ctx context.Context, pcmNo, deviceID string) error {
	_, err := c.post(ctx, "/vss/voice/openVoice.action", map[string]any{"pcmNo": pcmNo, "deviceId": deviceID})
	return err
}

// VoiceReport is the delivery report VSS posts to a voice package's callback
// URL (§3.21.6).
type VoiceReport struct {
	SessionID string
	DeviceNo  string
	Started   bool // status 1 = download started; 0 = download finished
	ErrCode   int  // 0 success
}

// ParseVoiceReport reads a delivery report. The PDF prints the keys with stray
// spaces ("sessionID ") and the status as a number, so keys are trimmed and
// matched without case, and numbers may arrive as strings.
func ParseVoiceReport(body []byte) (VoiceReport, error) {
	var m map[string]any
	if err := json.Unmarshal(body, &m); err != nil {
		return VoiceReport{}, err
	}
	var r VoiceReport
	for k, v := range m {
		switch strings.ToLower(strings.TrimSpace(k)) {
		case "sessionid":
			r.SessionID = strings.TrimSpace(fmt.Sprint(v))
		case "deviceno":
			if v != nil {
				r.DeviceNo = strings.TrimSpace(fmt.Sprint(v))
			}
		case "status":
			n, _ := toFloat(v)
			r.Started = n == 1
		case "errcode":
			n, _ := toFloat(v)
			r.ErrCode = int(n)
		}
	}
	if r.SessionID == "" {
		return r, fmt.Errorf("vss voice report: no sessionID")
	}
	return r, nil
}

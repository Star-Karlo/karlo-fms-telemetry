package dashcam

import (
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/karlo/fms/internal/caller"
	"github.com/karlo/fms/internal/vss"
)

// maxVoiceUpload bounds a voice package upload.
const maxVoiceUpload = 20 << 20

// WithControl turns on the control endpoints. auth must accept only
// the keys allowed to send commands (ingest.Handler.AuthorizedControl), never a
// device's ingest key: these endpoints send commands to cameras.
func (h *Handler) WithControl(c *Control, auth ControlAuthFunc) *Handler {
	h.ctl, h.ctlAuth = c, auth
	return h
}

func (h *Handler) controlRoutes(r chi.Router) {
	g := h.controlGated
	r.Get("/v1/dashcams/{deviceId}/settings", g(h.getSettings))
	r.Put("/v1/dashcams/{deviceId}/settings", g(h.putSettings))
	r.Post("/v1/dashcams/{deviceId}/text", g(h.sendText))
	r.Get("/v1/dashcams/{deviceId}/intercom", g(h.intercom))
	r.Get("/v1/dashcams/{deviceId}/listen", g(h.listen))
	r.Get("/v1/dashcams/{deviceId}/commands", g(h.commandLog))
	r.Post("/v1/dashcams/control-jobs", g(h.createControlJob))
	r.Get("/v1/dashcams/control-jobs/{jobId}", g(h.controlJob))
	r.Get("/v1/dashcams/voice-files", g(h.listVoiceFiles))
	r.Post("/v1/dashcams/voice-files", g(h.uploadVoiceFile))
	r.Delete("/v1/dashcams/voice-files/{packageNo}", g(h.deleteVoiceFile))
	// VSS calls this one; the secret in the path is its credential.
	r.Post("/v1/dashcams/voice-report/{secret}", h.voiceReport)
}

func (h *Handler) controlGated(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		name, ok := h.ctlAuth(r)
		if !ok {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "control needs the service key, a service token or a key that may change settings"})
			return
		}
		next(w, r.WithContext(caller.With(r.Context(), name)))
	}
}

// actorOf validates who asked: FMS or Kila names its user, e.g. "fms:user:42".
// What is returned, and logged, starts with the name of the key used.
func actorOf(w http.ResponseWriter, r *http.Request, a string) (string, bool) {
	a = strings.TrimSpace(a)
	if a == "" || len(a) > 200 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "actor is required (who asked, e.g. fms:user:42), at most 200 characters"})
		return "", false
	}
	return caller.Actor(r.Context(), a), true
}

// needDB refuses a write when there is nowhere to record it.
func (h *Handler) needDB(w http.ResponseWriter) bool {
	if h.ctl.pool == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "no database: commands are not sent unrecorded"})
		return false
	}
	return true
}

// badPayload answers a validation failure: 403 for a segment not allowed to
// be written, 400 otherwise.
func badPayload(w http.ResponseWriter, err error) {
	code := http.StatusBadRequest
	if errors.Is(err, errNotWritable) {
		code = http.StatusForbidden
	}
	writeJSON(w, code, map[string]string{"error": err.Error()})
}

// SettingsResponse is a camera's settings, by segment.
type SettingsResponse struct {
	DeviceID string `json:"device_id"`
	// Offline: the camera is not connected to VSS; nothing was read.
	Offline  bool                       `json:"offline"`
	Settings map[string]json.RawMessage `json:"settings,omitempty" swaggertype:"object"`
}

// getSettings godoc
//
//	@Summary		Read a camera's settings
//	@Description	Reads whole settings segments from the camera, live, through VSS (getVehicleSetting). Segment names (e.g. VERSIONINFO, JTBASE) are defined in Howen's Device Parameter Description Document; VSS cannot list them. The camera must be online: an offline camera answers offline=true. Logged in the camera's command log.
//	@Tags			dashcam control
//	@Produce		json
//	@Param			deviceId	path	string	true	"VSS device id"
//	@Param			segments	query	string	true	"comma-separated segment names, e.g. VERSIONINFO,JTBASE"
//	@Param			actor		query	string	true	"who asked, e.g. fms:user:42"
//	@Success		200	{object}	dashcam.SettingsResponse
//	@Failure		400	{object}	map[string]string
//	@Failure		502	{object}	map[string]string
//	@Security	IngestKey
//	@Security	ServiceToken
//	@Router			/v1/dashcams/{deviceId}/settings [get]
func (h *Handler) getSettings(w http.ResponseWriter, r *http.Request) {
	deviceID := chi.URLParam(r, "deviceId")
	actor, ok := actorOf(w, r, r.URL.Query().Get("actor"))
	if !ok {
		return
	}
	var segs []string
	for _, s := range strings.Split(r.URL.Query().Get("segments"), ",") {
		if s = strings.TrimSpace(s); s != "" {
			segs = append(segs, s)
		}
	}
	if len(segs) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "segments is required, e.g. segments=VERSIONINFO,JTBASE"})
		return
	}
	got, err := h.vss.GetSettings(r.Context(), deviceID, segs)
	var ae *vss.APIError
	offline := errors.As(err, &ae) && ae.Offline()
	h.ctl.audit(r.Context(), auditRow{device: deviceID, kind: "settings_read", actor: actor,
		request: map[string]any{"segments": segs}, result: got, err: err, offline: offline})
	if offline {
		writeJSON(w, http.StatusOK, SettingsResponse{DeviceID: deviceID, Offline: true})
		return
	}
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, SettingsResponse{DeviceID: deviceID, Settings: got})
}

// PutSettingsRequest changes fields of one or more segments.
type PutSettingsRequest struct {
	Actor string `json:"actor" example:"fms:user:42"`
	// Segment -> field -> value. A group inside a segment takes an object of
	// its fields, e.g. {"DMS":{"smoke_alarm":{"delay":"120"}}}. Only the fields
	// given are changed; a name the camera did not report is refused.
	Settings map[string]map[string]any `json:"settings" swaggertype:"object"`
}

// PutSettingsResponse is the camera's settings before and after the write.
type PutSettingsResponse struct {
	DeviceID string `json:"device_id"`
	Applied  bool   `json:"applied"`
	// Offline: the camera is not connected to VSS; nothing was changed.
	Offline bool                       `json:"offline"`
	Before  map[string]json.RawMessage `json:"before,omitempty" swaggertype:"object"`
	After   map[string]json.RawMessage `json:"after,omitempty" swaggertype:"object"`
}

// putSettings godoc
//
//	@Summary		Change a camera's settings now
//	@Description	Reads the segments, lays the given fields over them and writes the WHOLE segments back (apiVehicleSetting), and returns the camera's values before and after. Only segments listed in VSS_SETTINGS_WRITABLE may be written (403 otherwise); SERVER, DIALUP, JTBASE, UPGRADE, WIFI and POWER never are, even with *, because each can cut the camera off from VSS. The camera must be online: an offline camera answers applied=false, offline=true — use a control job to wait for it. Logged in the camera's command log with the before and after values.
//	@Tags			dashcam control
//	@Accept			json
//	@Produce		json
//	@Param			deviceId	path	string						true	"VSS device id"
//	@Param			body		body	dashcam.PutSettingsRequest	true	"segments and fields to change"
//	@Success		200	{object}	dashcam.PutSettingsResponse
//	@Failure		400	{object}	map[string]string
//	@Failure		403	{object}	map[string]string
//	@Failure		502	{object}	map[string]string
//	@Failure		503	{object}	map[string]string
//	@Security	IngestKey
//	@Security	ServiceToken
//	@Router			/v1/dashcams/{deviceId}/settings [put]
func (h *Handler) putSettings(w http.ResponseWriter, r *http.Request) {
	deviceID := chi.URLParam(r, "deviceId")
	var req PutSettingsRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "body must be JSON: {actor, settings}"})
		return
	}
	actor, ok := actorOf(w, r, req.Actor)
	if !ok {
		return
	}
	p := Payload{Settings: req.Settings}
	if err := h.ctl.validate(KindSettings, &p); err != nil {
		badPayload(w, err)
		return
	}
	if !h.needDB(w) {
		return
	}
	o := h.ctl.execute(r.Context(), KindSettings, p, deviceID, actor, "", "")
	if o.offline() {
		writeJSON(w, http.StatusOK, PutSettingsResponse{DeviceID: deviceID, Offline: true})
		return
	}
	if errors.Is(o.err, errBadChange) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": o.err.Error()})
		return
	}
	if o.err != nil {
		h.fail(w, o.err)
		return
	}
	after, _ := o.result.(map[string]json.RawMessage)
	writeJSON(w, http.StatusOK, PutSettingsResponse{DeviceID: deviceID, Applied: true, Before: o.before, After: after})
}

// TextRequest is a text for one camera.
type TextRequest struct {
	Actor   string `json:"actor" example:"fms:user:42"`
	Content string `json:"content" example:"Mohon istirahat di rest area berikutnya"`
	// Speak: the camera reads it aloud. false: shown on the camera's screen.
	Speak bool `json:"speak"`
}

// TextResponse says whether the camera got the text.
type TextResponse struct {
	Sent    bool `json:"sent"`
	Offline bool `json:"offline"`
}

// sendText godoc
//
//	@Summary		Send a text to one camera now
//	@Description	Shows the text on the camera's screen, or with speak=true has the camera read it aloud (text-to-speech). The camera must be online: an offline camera answers sent=false, offline=true — use a control job to wait for it. At most 500 characters.
//	@Tags			dashcam control
//	@Accept			json
//	@Produce		json
//	@Param			deviceId	path	string				true	"VSS device id"
//	@Param			body		body	dashcam.TextRequest	true	"the text"
//	@Success		200	{object}	dashcam.TextResponse
//	@Failure		400	{object}	map[string]string
//	@Failure		502	{object}	map[string]string
//	@Failure		503	{object}	map[string]string
//	@Security	IngestKey
//	@Security	ServiceToken
//	@Router			/v1/dashcams/{deviceId}/text [post]
func (h *Handler) sendText(w http.ResponseWriter, r *http.Request) {
	deviceID := chi.URLParam(r, "deviceId")
	var req TextRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 64<<10)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "body must be JSON: {actor, content, speak}"})
		return
	}
	actor, ok := actorOf(w, r, req.Actor)
	if !ok {
		return
	}
	p := Payload{Content: req.Content, Speak: req.Speak}
	if err := h.ctl.validate(KindText, &p); err != nil {
		badPayload(w, err)
		return
	}
	if !h.needDB(w) {
		return
	}
	o := h.ctl.execute(r.Context(), KindText, p, deviceID, actor, "", "")
	if o.offline() {
		writeJSON(w, http.StatusOK, TextResponse{Offline: true})
		return
	}
	if o.err != nil {
		h.fail(w, o.err)
		return
	}
	writeJSON(w, http.StatusOK, TextResponse{Sent: true})
}

// linkResponse is a minted listen or intercom page.
type linkResponse struct {
	URL string `json:"url"`
}

// intercom godoc
//
//	@Summary		Two-way voice page for one camera
//	@Description	Mints the VSS intercom page (dialog.html) for the browser to open in a frame with microphone permission (allow="microphone; autoplay"). The page is on the public VSS host's https port (443); its audio connects to port 36301, which needs a valid certificate too. The VSS token travels in the URL: open it at once, do not store it. One talker per camera at a time. Logged in the camera's command log.
//	@Tags			dashcam control
//	@Produce		json
//	@Param			deviceId	path	string	true	"VSS device id"
//	@Param			actor		query	string	true	"who asked, e.g. fms:user:42"
//	@Success		200	{object}	dashcam.linkResponse
//	@Failure		400	{object}	map[string]string
//	@Security	IngestKey
//	@Security	ServiceToken
//	@Router			/v1/dashcams/{deviceId}/intercom [get]
func (h *Handler) intercom(w http.ResponseWriter, r *http.Request) {
	deviceID := chi.URLParam(r, "deviceId")
	actor, ok := actorOf(w, r, r.URL.Query().Get("actor"))
	if !ok {
		return
	}
	u, err := h.vss.IntercomURL(r.Context(), deviceID)
	h.ctl.audit(r.Context(), auditRow{device: deviceID, kind: "intercom", actor: actor, err: err})
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, linkResponse{URL: u})
}

// listen godoc
//
//	@Summary		Listen-only page for one camera channel
//	@Description	Mints the VSS listen page (RealListen.html): the cabin audio of one channel, no talking back. The VSS token travels in the URL: open it at once, do not store it. Logged in the camera's command log.
//	@Tags			dashcam control
//	@Produce		json
//	@Param			deviceId	path	string	true	"VSS device id"
//	@Param			channel		query	int		false	"channel, from 1 (default 1)"
//	@Param			actor		query	string	true	"who asked, e.g. fms:user:42"
//	@Success		200	{object}	dashcam.linkResponse
//	@Failure		400	{object}	map[string]string
//	@Security	IngestKey
//	@Security	ServiceToken
//	@Router			/v1/dashcams/{deviceId}/listen [get]
func (h *Handler) listen(w http.ResponseWriter, r *http.Request) {
	deviceID := chi.URLParam(r, "deviceId")
	actor, ok := actorOf(w, r, r.URL.Query().Get("actor"))
	if !ok {
		return
	}
	ch, _ := strconv.Atoi(r.URL.Query().Get("channel"))
	u, err := h.vss.ListenURL(r.Context(), deviceID, ch)
	h.ctl.audit(r.Context(), auditRow{device: deviceID, kind: "listen", actor: actor, request: map[string]int{"channel": ch}, err: err})
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, linkResponse{URL: u})
}

// ControlJobRequest queues one command for many cameras.
type ControlJobRequest struct {
	// settings | setting_values | text | voice_issue | voice_play
	Kind      string   `json:"kind" example:"text"`
	Actor     string   `json:"actor" example:"fms:user:42"`
	DeviceIDs []string `json:"device_ids"`
	// How long to wait for offline cameras; default 1440 (24 h), max 10080 (7 days).
	ExpiresInMinutes int `json:"expires_in_minutes,omitempty"`
	// setting_values: Karlo key -> value, e.g. {"dms.phone.pre_record_s":10}.
	Values map[string]any `json:"values,omitempty" swaggertype:"object"`
	Payload
}

// ControlJobAccepted is a queued job.
type ControlJobAccepted struct {
	JobID   string `json:"job_id"`
	Cameras int    `json:"cameras"`
}

// createControlJob godoc
//
//	@Summary		Send one command to many cameras (queued)
//	@Description	Queues the command for every camera listed. Each camera gets it when it is online (checked every 30 s); a refusal is retried up to 3 times; a camera still offline when the job expires is marked expired. kind=settings takes settings (segments must be in VSS_SETTINGS_WRITABLE); kind=setting_values takes values by Karlo key, checked like PUT /settings/values (403 for a key not in the catalog or not confirmed, 400 for a value out of range), and is stored as a settings job with the camera's own fields: a camera VSS does not know, or whose model has no catalog, is failed with the reason while the others are queued, and it is 404 only when no camera can be used; kind=text takes content and speak; kind=voice_issue takes voice_package_no and delivers that package to each camera, finishing when VSS reports delivery; kind=voice_play takes pcm_no and has each camera play a PCM file it already holds. A camera's queued settings are sent one job at a time, oldest first. Poll GET /v1/dashcams/control-jobs/{jobId}.
//	@Tags			dashcam control
//	@Accept			json
//	@Produce		json
//	@Param			body	body	dashcam.ControlJobRequest	true	"the command and the cameras"
//	@Success		202	{object}	dashcam.ControlJobAccepted
//	@Failure		400	{object}	map[string]string
//	@Failure		403	{object}	map[string]string
//	@Failure		404	{object}	map[string]string
//	@Failure		502	{object}	map[string]string
//	@Failure		503	{object}	map[string]string
//	@Security	IngestKey
//	@Security	ServiceToken
//	@Router			/v1/dashcams/control-jobs [post]
func (h *Handler) createControlJob(w http.ResponseWriter, r *http.Request) {
	var req ControlJobRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "body must be JSON: {kind, actor, device_ids, ...}"})
		return
	}
	actor, ok := actorOf(w, r, req.Actor)
	if !ok {
		return
	}
	byKey := req.Kind == KindSettingValues
	if !byKey {
		if err := h.ctl.validate(req.Kind, &req.Payload); err != nil {
			badPayload(w, err)
			return
		}
	}
	devices := dedupe(req.DeviceIDs)
	if len(devices) == 0 || len(devices) > maxJobDevices {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "device_ids needs 1 to 1000 cameras"})
		return
	}
	ttl := defaultJobTTL
	if req.ExpiresInMinutes > 0 {
		ttl = min(time.Duration(req.ExpiresInMinutes)*time.Minute, maxJobTTL)
	}
	kind, payload := req.Kind, req.Payload
	var refused map[string]string
	if byKey {
		var changes map[string]map[string]any
		if changes, refused, ok = h.settingsByKey(w, r, devices, req.Values); !ok {
			return
		}
		kind, payload = KindSettings, Payload{Settings: changes}
	}
	if !h.needDB(w) {
		return
	}
	id, err := h.ctl.createJob(r.Context(), kind, payload, actor, devices, refused, ttl)
	if err != nil {
		log.Printf("dashcam control: create job: %v", err)
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "control queue unavailable"})
		return
	}
	writeJSON(w, http.StatusAccepted, ControlJobAccepted{JobID: id, Cameras: len(devices)})
}

// settingsByKey turns values by Karlo key into the camera fields of one job for
// devices. refused holds the cameras that cannot take them, with the reason.
// When no job can be made it answers the request itself and ok is false.
func (h *Handler) settingsByKey(w http.ResponseWriter, r *http.Request, devices []string, values map[string]any) (changes map[string]map[string]any, refused map[string]string, ok bool) {
	// One list, not deviceModel: that would be a VSS call per camera.
	known, err := h.vss.ListDevices(r.Context(), "")
	if err != nil {
		h.fail(w, err)
		return nil, nil, false
	}
	models := make(map[string]string, len(known))
	for _, d := range known {
		models[d.DeviceNo] = d.DeviceType
	}
	refused = map[string]string{}
	checked := map[*Catalog]bool{}
	for _, d := range devices {
		model, found := models[d]
		if !found {
			refused[d] = "VSS has no device " + d
			continue
		}
		c, found := CatalogFor(model)
		if !found {
			refused[d] = "no settings catalog for model " + model
			continue
		}
		if checked[c] {
			continue
		}
		checked[c] = true
		fields, err := c.changesFor(values)
		if err != nil {
			badPayload(w, err)
			return nil, nil, false
		}
		if changes != nil && !reflect.DeepEqual(fields, changes) {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "these cameras' models keep the settings in different fields; send one job per model"})
			return nil, nil, false
		}
		changes = fields
	}
	if len(refused) == len(devices) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "none of these cameras can take settings by key: " + refused[devices[0]]})
		return nil, nil, false
	}
	return changes, refused, true
}

func dedupe(in []string) []string {
	seen := map[string]bool{}
	out := []string{}
	for _, d := range in {
		if d = strings.TrimSpace(d); d != "" && !seen[d] {
			seen[d] = true
			out = append(out, d)
		}
	}
	return out
}

// ControlTarget is one camera's state in a job.
type ControlTarget struct {
	DeviceID string `json:"device_id"`
	// pending (waiting for the camera) | sending | delivering (voice on its way) | done | failed | expired
	Status    string          `json:"status"`
	Attempts  int             `json:"attempts"`
	LastError *string         `json:"last_error"`
	Result    json.RawMessage `json:"result,omitempty" swaggertype:"object"`
	UpdatedAt string          `json:"updated_at"`
}

// ControlJob is a job and where each camera stands.
type ControlJob struct {
	ID        string          `json:"id"`
	Kind      string          `json:"kind"`
	Actor     string          `json:"actor"`
	Payload   json.RawMessage `json:"payload" swaggertype:"object"`
	CreatedAt string          `json:"created_at"`
	ExpiresAt string          `json:"expires_at"`
	// Cameras per status.
	Counts  map[string]int  `json:"counts"`
	Targets []ControlTarget `json:"targets"`
}

// controlJob godoc
//
//	@Summary		A control job and each camera's state
//	@Tags			dashcam control
//	@Produce		json
//	@Param			jobId	path	string	true	"job id"
//	@Success		200	{object}	dashcam.ControlJob
//	@Failure		404	{object}	map[string]string
//	@Failure		503	{object}	map[string]string
//	@Security	IngestKey
//	@Security	ServiceToken
//	@Router			/v1/dashcams/control-jobs/{jobId} [get]
func (h *Handler) controlJob(w http.ResponseWriter, r *http.Request) {
	if !h.needDB(w) {
		return
	}
	id := chi.URLParam(r, "jobId")
	var j ControlJob
	var created, expires time.Time
	err := h.ctl.pool.QueryRow(r.Context(), `
SELECT id, kind, actor, payload, created_at, expires_at FROM dashcam_control_jobs WHERE id = $1`, id).
		Scan(&j.ID, &j.Kind, &j.Actor, &j.Payload, &created, &expires)
	if errors.Is(err, pgx.ErrNoRows) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "job not found"})
		return
	}
	if err != nil {
		log.Printf("dashcam control: job %s: %v", id, err)
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "control queue unavailable"})
		return
	}
	j.CreatedAt, j.ExpiresAt = created.UTC().Format(time.RFC3339), expires.UTC().Format(time.RFC3339)
	rows, err := h.ctl.pool.Query(r.Context(), `
SELECT device_id, status, attempts, last_error, result, updated_at
FROM dashcam_control_targets WHERE job_id = $1 ORDER BY device_id`, id)
	if err != nil {
		log.Printf("dashcam control: job %s targets: %v", id, err)
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "control queue unavailable"})
		return
	}
	defer rows.Close()
	j.Counts, j.Targets = map[string]int{}, []ControlTarget{}
	for rows.Next() {
		var t ControlTarget
		var at time.Time
		if err := rows.Scan(&t.DeviceID, &t.Status, &t.Attempts, &t.LastError, &t.Result, &at); err != nil {
			log.Printf("dashcam control: job %s scan: %v", id, err)
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "control queue unavailable"})
			return
		}
		t.UpdatedAt = at.UTC().Format(time.RFC3339)
		j.Counts[t.Status]++
		j.Targets = append(j.Targets, t)
	}
	writeJSON(w, http.StatusOK, j)
}

// CommandDTO is one entry of a camera's command log.
type CommandDTO struct {
	ID      int64           `json:"id"`
	Kind    string          `json:"kind"`
	Actor   string          `json:"actor"`
	JobID   *string         `json:"job_id"`
	Request json.RawMessage `json:"request,omitempty" swaggertype:"object"`
	Before  json.RawMessage `json:"before,omitempty" swaggertype:"object"`
	Result  json.RawMessage `json:"result,omitempty" swaggertype:"object"`
	// ok | offline | failed
	Outcome string  `json:"outcome"`
	Error   *string `json:"error"`
	At      string  `json:"at"`
}

// commandLog godoc
//
//	@Summary		A camera's command log
//	@Description	Every command sent to the camera through this service (settings read and written, texts, voice) and every listen or intercom link minted, with who asked and the outcome. Newest first.
//	@Tags			dashcam control
//	@Produce		json
//	@Param			deviceId	path	string	true	"VSS device id"
//	@Param			limit		query	int		false	"max rows (default 100, max 1000)"
//	@Success		200	{array}		dashcam.CommandDTO
//	@Failure		503	{object}	map[string]string
//	@Security	IngestKey
//	@Security	ServiceToken
//	@Router			/v1/dashcams/{deviceId}/commands [get]
func (h *Handler) commandLog(w http.ResponseWriter, r *http.Request) {
	if !h.needDB(w) {
		return
	}
	limit := 100
	if v, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil && v > 0 && v <= 1000 {
		limit = v
	}
	rows, err := h.ctl.pool.Query(r.Context(), `
SELECT id, kind, actor, job_id, request, before, result, outcome, error, created_at
FROM dashcam_commands WHERE device_id = $1 ORDER BY created_at DESC, id DESC LIMIT $2`,
		chi.URLParam(r, "deviceId"), limit)
	if err != nil {
		log.Printf("dashcam control: command log: %v", err)
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "command log unavailable"})
		return
	}
	defer rows.Close()
	out := []CommandDTO{}
	for rows.Next() {
		var c CommandDTO
		var at time.Time
		if err := rows.Scan(&c.ID, &c.Kind, &c.Actor, &c.JobID, &c.Request, &c.Before, &c.Result, &c.Outcome, &c.Error, &at); err != nil {
			log.Printf("dashcam control: command log scan: %v", err)
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "command log unavailable"})
			return
		}
		c.At = at.UTC().Format(time.RFC3339)
		out = append(out, c)
	}
	writeJSON(w, http.StatusOK, out)
}

// listVoiceFiles godoc
//
//	@Summary		Voice packages stored on VSS
//	@Tags			dashcam control
//	@Produce		json
//	@Success		200	{array}		dashcam.VoiceFileDTO
//	@Failure		502	{object}	map[string]string
//	@Security	IngestKey
//	@Security	ServiceToken
//	@Router			/v1/dashcams/voice-files [get]
func (h *Handler) listVoiceFiles(w http.ResponseWriter, r *http.Request) {
	files, err := h.vss.ListVoiceFiles(r.Context())
	if err != nil {
		h.fail(w, err)
		return
	}
	out := make([]VoiceFileDTO, 0, len(files))
	for _, f := range files {
		out = append(out, VoiceFileDTO{VoicePackageNo: f.PackageNo, Name: f.PackageName, FileName: f.FileName,
			SizeBytes: f.Size, UploadedBy: f.CreatedBy, UploadedAt: f.CreatedAt})
	}
	writeJSON(w, http.StatusOK, out)
}

// VoiceFileDTO is one voice package on VSS. uploaded_at is VSS's local time
// as VSS prints it.
type VoiceFileDTO struct {
	VoicePackageNo string `json:"voice_package_no"`
	Name           string `json:"name"`
	FileName       string `json:"file_name"`
	SizeBytes      int64  `json:"size_bytes"`
	UploadedBy     string `json:"uploaded_by"`
	UploadedAt     string `json:"uploaded_at"`
}

// VoiceUploaded is a stored voice package.
type VoiceUploaded struct {
	VoicePackageNo string `json:"voice_package_no"`
}

// uploadVoiceFile godoc
//
//	@Summary		Upload a voice package to VSS
//	@Description	Stores a .tar of PCM voice files on VSS. Deliver it to cameras with a voice_issue control job, then play a file from it with voice_play. At most 20 MB.
//	@Tags			dashcam control
//	@Accept			multipart/form-data
//	@Produce		json
//	@Param			file	formData	file	true	"the voice package (.tar)"
//	@Param			name	formData	string	true	"a name people will recognise"
//	@Param			actor	formData	string	true	"who asked, e.g. fms:user:42"
//	@Success		201	{object}	dashcam.VoiceUploaded
//	@Failure		400	{object}	map[string]string
//	@Failure		502	{object}	map[string]string
//	@Security	IngestKey
//	@Security	ServiceToken
//	@Router			/v1/dashcams/voice-files [post]
func (h *Handler) uploadVoiceFile(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxVoiceUpload+1<<20)
	if err := r.ParseMultipartForm(maxVoiceUpload); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "multipart form with file, name, actor; at most 20 MB"})
		return
	}
	actor, ok := actorOf(w, r, r.FormValue("actor"))
	if !ok {
		return
	}
	name := strings.TrimSpace(r.FormValue("name"))
	f, hdr, err := r.FormFile("file")
	if err != nil || name == "" || !strings.EqualFold(filepath.Ext(hdr.Filename), ".tar") {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "file (.tar) and name are required"})
		return
	}
	defer f.Close()
	body, err := io.ReadAll(io.LimitReader(f, maxVoiceUpload+1))
	if err != nil || len(body) == 0 || len(body) > maxVoiceUpload {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "the file is empty or over 20 MB"})
		return
	}
	no := randomID("kv", 6)
	if err := h.vss.AddVoiceFile(r.Context(), no, name, h.ctl.callbackURL(), filepath.Base(hdr.Filename), body); err != nil {
		h.fail(w, err)
		return
	}
	log.Printf("dashcam control: voice package %s (%q, %d bytes) uploaded by %s", no, name, len(body), actor)
	writeJSON(w, http.StatusCreated, VoiceUploaded{VoicePackageNo: no})
}

// deleteVoiceFile godoc
//
//	@Summary		Delete a voice package from VSS
//	@Tags			dashcam control
//	@Produce		json
//	@Param			packageNo	path	string	true	"voice package number"
//	@Success		204
//	@Failure		502	{object}	map[string]string
//	@Security	IngestKey
//	@Security	ServiceToken
//	@Router			/v1/dashcams/voice-files/{packageNo} [delete]
func (h *Handler) deleteVoiceFile(w http.ResponseWriter, r *http.Request) {
	if err := h.vss.DeleteVoiceFile(r.Context(), chi.URLParam(r, "packageNo")); err != nil {
		h.fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// voiceReport receives VSS's voice delivery report. Not in Swagger: VSS is
// the only caller, and the path secret is its credential.
func (h *Handler) voiceReport(w http.ResponseWriter, r *http.Request) {
	if !h.ctl.validSecret(chi.URLParam(r, "secret")) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
		return
	}
	if !h.needDB(w) {
		return
	}
	body, _ := io.ReadAll(io.LimitReader(r.Body, 64<<10))
	rep, err := vss.ParseVoiceReport(body)
	if err != nil {
		log.Printf("dashcam control: voice report unreadable: %v (%.200s)", err, body)
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	found, err := h.ctl.voiceReport(r.Context(), rep)
	if err != nil {
		log.Printf("dashcam control: voice report %s: %v", rep.SessionID, err)
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "control queue unavailable"})
		return
	}
	if !found {
		log.Printf("dashcam control: voice report for unknown or finished delivery %s", rep.SessionID)
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

// missingTable reports whether err is Postgres "table does not exist" — the
// control tables before `telmigrate dashcamcontrol` has run.
func missingTable(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "42P01"
}

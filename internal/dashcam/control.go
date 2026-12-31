package dashcam

// Control: commands sent TO the cameras through VSS — device settings, text
// (shown or spoken), voice packages — plus the listen and intercom links.
//
// Two ways in:
//   - direct, one camera, answered at once: read/write settings, send a text,
//     mint a listen or intercom link. An offline camera answers offline=true.
//   - a control job, many cameras, queued: settings, text, voice delivery,
//     voice playback. Each camera gets the command when it is online; a
//     failure is retried up to maxAttempts times; a camera still offline when
//     the job expires is marked expired. Voice delivery finishes when VSS
//     posts its delivery report to /v1/vr/{secret}.
//
// Every command that reaches a camera, and every link minted, is written to
// dashcam_commands with the caller's `actor`. Writes refuse to run without the
// database, so nothing reaches a camera unrecorded.
//
// WHO MAY DO THIS is FMS's (or Kila's) decision, made before the call: this
// service is tenant-agnostic. The control endpoints therefore accept only the
// shared service key, a platform service token or an ingest key named in
// CONTROL_KEY_NAMES — never a device's own ingest key (see
// ingest.Handler.AuthorizedControl). The logged actor starts with that key's name.
//
// SETTINGS SAFETY: a settings write may only touch segments listed in
// VSS_SETTINGS_WRITABLE ("*" = any). Empty = no writes at all. The segments in
// neverWritable are refused even with "*": each can cut a camera off from VSS,
// which takes a truck visit to undo. A write by Karlo key is checked against the
// camera model's catalog instead, whose entries are never in those segments.
//
// Restart, factory reset, fuel cut and power cut (apiVehicleControl actions
// 1, 2, 5-8) are deliberately not offered.

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/karlo/fms/internal/vss"
)

// Control job kinds.
const (
	KindSettings   = "settings"
	KindText       = "text"
	KindVoiceIssue = "voice_issue"
	KindVoicePlay  = "voice_play"
	// KindSettingValues asks for settings by Karlo key. The job is stored as
	// KindSettings, carrying the camera's own fields.
	KindSettingValues = "setting_values"
)

// Target states.
const (
	statusPending    = "pending"
	statusSending    = "sending"
	statusDelivering = "delivering"
	statusDone       = "done"
	statusFailed     = "failed"
	statusExpired    = "expired"
)

const (
	// maxAttempts is how often a camera that is online but refuses a command
	// is tried before the target fails. Offline time does not count.
	maxAttempts = 3
	// maxTextRunes bounds a text: a camera screen or a spoken message, not a letter.
	maxTextRunes = 500
	// maxJobDevices bounds one job.
	maxJobDevices = 1000
	// defaultJobTTL / maxJobTTL: how long a job waits for offline cameras.
	defaultJobTTL = 24 * time.Hour
	maxJobTTL     = 7 * 24 * time.Hour
	// sendingStale returns a target claimed by a task that died mid-send to
	// pending. The camera may then get the command twice; settings and text
	// are safe to repeat.
	sendingStale = 5 * time.Minute
	// deliveringStale fails a voice delivery VSS never reported on.
	deliveringStale = 2 * time.Hour
)

// ControlConfig is the control feature's settings.
type ControlConfig struct {
	// Writable lists the settings segments a write may touch; "*" = any.
	Writable []string
	// CallbackBase is this service's public root as VSS reaches it, e.g.
	// "https://fms-tracking.karlo.id". With CallbackSecret it forms the voice
	// delivery report URL. Empty = voice deliveries finish as "done" when VSS
	// accepts them, unconfirmed.
	CallbackBase   string
	CallbackSecret string
	// Every is the queue runner's interval (default 30 s).
	Every time.Duration
}

// Control sends commands to cameras and runs the queue.
type Control struct {
	vss  *vss.Client
	pool *pgxpool.Pool
	cfg  ControlConfig
	any  bool
	seg  map[string]bool
}

// NewControl builds the control service.
func NewControl(client *vss.Client, pool *pgxpool.Pool, cfg ControlConfig) *Control {
	c := &Control{vss: client, pool: pool, cfg: cfg, seg: map[string]bool{}}
	for _, s := range cfg.Writable {
		switch s = strings.TrimSpace(s); s {
		case "":
		case "*":
			c.any = true
		default:
			c.seg[s] = true
		}
	}
	if c.cfg.Every <= 0 {
		c.cfg.Every = 30 * time.Second
	}
	return c
}

// neverWritable are the segments no settings write may touch, whatever
// VSS_SETTINGS_WRITABLE says. Names are the postKey values in VSS web's
// js/parameter/MDVR_web.js. Each can cut a camera off from VSS:
//   - SERVER: the center server addresses and ports
//   - DIALUP: the mobile APN, user and password
//   - JTBASE: the device id the camera registers with, and the center protocols
//   - UPGRADE: the firmware upgrade server
//   - WIFI: includes the 4G proxy setting
//   - POWER: low-voltage cut-off, shutdown delay and timed power off; a wrong
//     value keeps the camera switched off
//
// Change these in VSS web, by someone who can reach the truck.
var neverWritable = map[string]bool{"SERVER": true, "DIALUP": true, "JTBASE": true, "UPGRADE": true, "WIFI": true, "POWER": true}

// writable reports whether a settings write may touch the segment.
func (c *Control) writable(segment string) bool {
	if neverWritable[strings.ToUpper(strings.TrimSpace(segment))] {
		return false
	}
	return c.any || c.seg[segment]
}

// voiceReportPath is short on purpose: VSS refuses the whole voice package when
// the report URL is too long for its database.
const voiceReportPath = "/v1/vr/"

// callbackURL is where VSS posts voice delivery reports, or "" when not set up.
func (c *Control) callbackURL() string {
	if c.cfg.CallbackBase == "" || c.cfg.CallbackSecret == "" {
		return ""
	}
	return strings.TrimRight(c.cfg.CallbackBase, "/") + voiceReportPath + c.cfg.CallbackSecret
}

// validSecret compares a presented callback secret in constant time.
func (c *Control) validSecret(s string) bool {
	return c.cfg.CallbackSecret != "" && subtle.ConstantTimeCompare([]byte(s), []byte(c.cfg.CallbackSecret)) == 1
}

// Payload is what a command carries; which fields apply depends on the kind.
type Payload struct {
	// settings: segment -> field -> value, e.g. {"JTBASE":{"gpsinterval1":"10"}}.
	Settings map[string]map[string]any `json:"settings,omitempty"`
	// text: the message, and whether the camera speaks it (else shows it).
	Content string `json:"content,omitempty"`
	Speak   bool   `json:"speak,omitempty"`
	// voice_issue: the voice package (from POST /v1/dashcams/voice-files) to deliver.
	VoicePackageNo string `json:"voice_package_no,omitempty"`
	// voice_play: the PCM file on the camera to play.
	PCMNo string `json:"pcm_no,omitempty"`
}

// errNotWritable marks a settings write to a segment outside VSS_SETTINGS_WRITABLE.
var errNotWritable = errors.New("not writable")

// validate checks a payload for its kind.
func (c *Control) validate(kind string, p *Payload) error {
	switch kind {
	case KindSettings:
		if len(p.Settings) == 0 {
			return errors.New("settings is required: {\"SEGMENT\":{\"field\":\"value\"}}")
		}
		for seg, fields := range p.Settings {
			if strings.TrimSpace(seg) == "" || len(fields) == 0 {
				return errors.New("every settings segment needs a name and at least one field")
			}
			if neverWritable[strings.ToUpper(strings.TrimSpace(seg))] {
				return fmt.Errorf("%w: segment %q can cut the camera off from VSS and is never written through the API; change it in VSS web", errNotWritable, seg)
			}
			if !c.writable(seg) {
				return fmt.Errorf("%w: segment %q is not in VSS_SETTINGS_WRITABLE", errNotWritable, seg)
			}
		}
	case KindText:
		p.Content = strings.TrimSpace(p.Content)
		if p.Content == "" || utf8.RuneCountInString(p.Content) > maxTextRunes {
			return fmt.Errorf("content is required, at most %d characters", maxTextRunes)
		}
	case KindVoiceIssue:
		if strings.TrimSpace(p.VoicePackageNo) == "" {
			return errors.New("voice_package_no is required")
		}
	case KindVoicePlay:
		if strings.TrimSpace(p.PCMNo) == "" {
			return errors.New("pcm_no is required")
		}
	default:
		return fmt.Errorf("kind must be one of %s, %s, %s, %s, %s", KindSettings, KindSettingValues, KindText, KindVoiceIssue, KindVoicePlay)
	}
	return nil
}

// segments lists a settings payload's segment names.
func (p Payload) segments() []string {
	out := make([]string, 0, len(p.Settings))
	for s := range p.Settings {
		out = append(out, s)
	}
	return out
}

// outcome is what one command did.
type outcome struct {
	status string // done | delivering (target states)
	before map[string]json.RawMessage
	result any
	err    error
}

func (o outcome) offline() bool {
	var ae *vss.APIError
	return errors.As(o.err, &ae) && ae.Offline()
}

// execute sends one command to one camera and records it in dashcam_commands.
// sessionID is the target's (voice delivery reports echo it); jobID is "" for
// a direct call.
func (c *Control) execute(ctx context.Context, kind string, p Payload, deviceID, actor, jobID, sessionID string) outcome {
	var o outcome
	switch kind {
	case KindSettings:
		// Read first: the audit log keeps what the camera had, and a camera
		// that cannot be read is not written blind.
		before, err := c.vss.GetSettings(ctx, deviceID, p.segments())
		if err != nil {
			o.err = err
			break
		}
		o.before = before
		full, err := mergeSettings(before, p.Settings)
		if err != nil {
			o.err = err
			break
		}
		after, err := c.vss.SetSettings(ctx, deviceID, full)
		o.result, o.err, o.status = after, err, statusDone
	case KindText:
		o.err, o.status = c.vss.SendText(ctx, deviceID, p.Content, p.Speak), statusDone
	case KindVoiceIssue:
		o.err, o.status = c.vss.IssueVoiceFile(ctx, p.VoicePackageNo, deviceID, sessionID), statusDelivering
		if c.callbackURL() == "" {
			o.status = statusDone // no delivery report will come
		}
	case KindVoicePlay:
		o.err, o.status = c.vss.OpenVoice(ctx, p.PCMNo, deviceID), statusDone
	}
	c.audit(ctx, auditRow{device: deviceID, kind: kind, actor: actor, jobID: jobID, request: p, before: o.before, result: o.result, err: o.err, offline: o.offline()})
	return o
}

// errBadChange marks a settings change that does not fit the segments the
// camera just reported (a misspelt name, a value over a group). Nothing was
// written; it is the caller's mistake, not the platform's.
var errBadChange = errors.New("change does not fit the camera's settings")

// mergeSettings lays the requested fields over each segment as the camera
// just reported it, so the write carries WHOLE segments. The API PDF's write
// example sends a whole segment and never says a partial one is accepted; if
// the camera took a partial segment as the full one, every field left out
// could be reset. A segment the camera returned no fields for is refused
// rather than written blind.
func mergeSettings(before map[string]json.RawMessage, changes map[string]map[string]any) (map[string]map[string]any, error) {
	out := make(map[string]map[string]any, len(changes))
	for seg, fields := range changes {
		cur := map[string]any{}
		if raw, ok := before[seg]; ok {
			if err := json.Unmarshal(raw, &cur); err != nil {
				return nil, fmt.Errorf("%w: segment %s as read from the camera is not an object: %v", errBadChange, seg, err)
			}
		}
		if len(cur) == 0 {
			return nil, fmt.Errorf("%w: the camera returned no fields for segment %s; not writing it blind", errBadChange, seg)
		}
		if err := mergeInto(cur, fields, seg); err != nil {
			return nil, err
		}
		out[seg] = cur
	}
	return out, nil
}

// mergeInto lays change over cur in place. It goes down into groups, so a
// change to DMS.smoke_alarm.delay keeps every other smoke_alarm field: the
// DMS and ADAS segments hold one group per alarm. It refuses a field the
// camera did not report (the camera's own names have typos such as
// close_eys_alarm, and a misspelt field would be sent and ignored without a
// word), a value where the camera has a group and a group where it has a
// value. A number for a field the camera reports as text is sent as text, as
// the camera reports it; true/false for such a field is refused, because the
// camera writes switches as "0"/"1".
func mergeInto(cur, change map[string]any, path string) error {
	for k, v := range change {
		p := path + "." + k
		old, ok := cur[k]
		if !ok {
			return fmt.Errorf("%w: the camera has no field %s; check the name against a settings read", errBadChange, p)
		}
		oldGroup, oldIsGroup := old.(map[string]any)
		newGroup, newIsGroup := v.(map[string]any)
		switch {
		case oldIsGroup && newIsGroup:
			if err := mergeInto(oldGroup, newGroup, p); err != nil {
				return err
			}
		case oldIsGroup:
			return fmt.Errorf("%w: %s is a group of fields on the camera; send the fields inside it", errBadChange, p)
		case newIsGroup:
			return fmt.Errorf("%w: %s is a single value on the camera, not a group", errBadChange, p)
		default:
			val, err := asCameraValue(old, v, p)
			if err != nil {
				return err
			}
			cur[k] = val
		}
	}
	return nil
}

// asCameraValue sends v the way the camera reported the field it replaces.
func asCameraValue(old, v any, path string) (any, error) {
	if _, text := old.(string); !text {
		return v, nil
	}
	switch n := v.(type) {
	case float64:
		return strconv.FormatFloat(n, 'f', -1, 64), nil
	case json.Number:
		return n.String(), nil
	case bool:
		return nil, fmt.Errorf("%w: %s: send \"1\" or \"0\", as the camera reports it, not true/false", errBadChange, path)
	}
	return v, nil
}

// auditRow is one dashcam_commands row.
type auditRow struct {
	device, kind, actor, jobID string
	request                    any
	before                     map[string]json.RawMessage
	result                     any
	err                        error
	offline                    bool
}

// audit writes the row. A failure is logged, not returned: the command has
// already reached the camera.
func (c *Control) audit(ctx context.Context, a auditRow) {
	if c.pool == nil {
		return
	}
	out, errText := "ok", ""
	switch {
	case a.offline:
		out, errText = "offline", "camera offline"
	case a.err != nil:
		out, errText = "failed", a.err.Error()
	}
	var before any
	if a.before != nil {
		before = a.before
	}
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_, err := c.pool.Exec(cctx, `
INSERT INTO dashcam_commands (device_id, kind, actor, job_id, request, before, result, outcome, error)
VALUES ($1, $2, $3, NULLIF($4, ''), $5, $6, $7, $8, NULLIF($9, ''))`,
		a.device, a.kind, a.actor, a.jobID, jsonOrNil(a.request), jsonOrNil(before), jsonOrNil(a.result), out, errText)
	if err != nil {
		log.Printf("dashcam control: audit %s %s by %s: %v", a.kind, a.device, a.actor, err)
	}
}

// jsonOrNil marshals v for a jsonb column; nil stays NULL.
func jsonOrNil(v any) []byte {
	if v == nil {
		return nil
	}
	b, err := json.Marshal(v)
	if err != nil || string(b) == "null" {
		return nil
	}
	return b
}

func randomID(prefix string, n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return prefix + hex.EncodeToString(b)
}

// ---- jobs ------------------------------------------------------------------

// createJob stores a job and one target per camera: pending, or failed with the
// reason for a camera in refused, which is then never sent to.
func (c *Control) createJob(ctx context.Context, kind string, p Payload, actor string, devices []string, refused map[string]string, ttl time.Duration) (string, error) {
	id := randomID("cj_", 8)
	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `
INSERT INTO dashcam_control_jobs (id, kind, payload, actor, expires_at) VALUES ($1, $2, $3, $4, $5)`,
		id, kind, jsonOrNil(p), actor, time.Now().Add(ttl)); err != nil {
		return "", err
	}
	b := &pgx.Batch{}
	for _, d := range devices {
		status, reason := statusPending, refused[d]
		if reason != "" {
			status = statusFailed
		}
		b.Queue(`INSERT INTO dashcam_control_targets (job_id, device_id, session_id, status, last_error) VALUES ($1, $2, $3, $4, NULLIF($5, ''))`,
			id, d, randomID("s", 8), status, reason)
	}
	if err := tx.SendBatch(ctx, b).Close(); err != nil {
		return "", err
	}
	return id, tx.Commit(ctx)
}

// Run works the queue until ctx ends. Without a database there is no queue.
func (c *Control) Run(ctx context.Context) {
	if c.pool == nil || !c.vss.Enabled() {
		return
	}
	t := time.NewTicker(c.cfg.Every)
	defer t.Stop()
	for {
		c.tick(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// claimed is one target taken for sending.
type claimed struct {
	jobID, deviceID, sessionID, kind, actor string
	attempts                                int
	payload                                 Payload
}

// tick tidies the queue, then sends to every waiting camera that is online.
func (c *Control) tick(ctx context.Context) {
	c.housekeep(ctx)

	var waiting bool
	if err := c.pool.QueryRow(ctx, `
SELECT EXISTS (SELECT 1 FROM dashcam_control_targets t JOIN dashcam_control_jobs j ON j.id = t.job_id
               WHERE t.status = 'pending' AND j.expires_at > now())`).Scan(&waiting); err != nil {
		if !missingTable(err) {
			log.Printf("dashcam control: queue check: %v", err)
		}
		return
	}
	if !waiting {
		return // no VSS call while the queue is empty
	}
	devices, err := c.vss.ListDevices(ctx, "")
	if err != nil {
		log.Printf("dashcam control: device list: %v", err)
		return
	}
	online := []string{}
	for _, d := range devices {
		if d.Online() {
			online = append(online, d.DeviceNo)
		}
	}
	if len(online) == 0 {
		return
	}
	batch, err := c.claim(ctx, online)
	if err != nil {
		log.Printf("dashcam control: claim: %v", err)
		return
	}
	for _, t := range batch {
		o := c.execute(ctx, t.kind, t.payload, t.deviceID, t.actor, t.jobID, t.sessionID)
		c.settle(ctx, t, o)
	}
}

// claim marks up to 50 waiting targets of online cameras as sending, oldest
// job first. SKIP LOCKED keeps two ingest tasks from sending the same command.
// A camera's settings jobs go one at a time: sent together, an older one that
// fails and is retried would overwrite the newer value.
func (c *Control) claim(ctx context.Context, online []string) ([]claimed, error) {
	rows, err := c.pool.Query(ctx, `
WITH c AS (
  SELECT t.job_id, t.device_id
  FROM dashcam_control_targets t JOIN dashcam_control_jobs j ON j.id = t.job_id
  WHERE t.status = 'pending' AND j.expires_at > now() AND t.device_id = ANY($1)
    AND NOT (j.kind = 'settings' AND EXISTS (
      SELECT 1 FROM dashcam_control_targets ot JOIN dashcam_control_jobs oj ON oj.id = ot.job_id
      WHERE ot.device_id = t.device_id AND ot.status IN ('pending', 'sending') AND oj.kind = 'settings'
        AND (oj.created_at, oj.id) < (j.created_at, j.id)))
  ORDER BY j.created_at
  LIMIT 50
  FOR UPDATE OF t SKIP LOCKED
)
UPDATE dashcam_control_targets t
SET status = 'sending', attempts = t.attempts + 1, updated_at = now()
FROM c, dashcam_control_jobs j
WHERE t.job_id = c.job_id AND t.device_id = c.device_id AND j.id = t.job_id
RETURNING t.job_id, t.device_id, t.session_id, t.attempts, j.kind, j.actor, j.payload`, online)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []claimed
	for rows.Next() {
		var t claimed
		var raw []byte
		if err := rows.Scan(&t.jobID, &t.deviceID, &t.sessionID, &t.attempts, &t.kind, &t.actor, &raw); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(raw, &t.payload); err != nil {
			return nil, fmt.Errorf("job %s payload: %w", t.jobID, err)
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// settle records a target's result. Offline goes back to waiting without
// using up an attempt. Only a target still marked sending is changed, so a
// voice delivery report that arrived first is not overwritten.
func (c *Control) settle(ctx context.Context, t claimed, o outcome) {
	status, attempts, errText := o.status, t.attempts, ""
	switch {
	case o.offline():
		status, attempts, errText = statusPending, t.attempts-1, "camera offline"
	case o.err != nil:
		status, errText = statusPending, o.err.Error()
		if t.attempts >= maxAttempts {
			status = statusFailed
		}
	}
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if _, err := c.pool.Exec(cctx, `
UPDATE dashcam_control_targets
SET status = $3, attempts = $4, last_error = NULLIF($5, ''), result = COALESCE($6, result), updated_at = now()
WHERE job_id = $1 AND device_id = $2 AND status = 'sending'`,
		t.jobID, t.deviceID, status, attempts, errText, jsonOrNil(o.result)); err != nil {
		log.Printf("dashcam control: settle %s/%s: %v", t.jobID, t.deviceID, err)
	}
}

// housekeep expires targets whose job ran out, returns stuck sends to the
// queue, and fails voice deliveries VSS never reported on.
func (c *Control) housekeep(ctx context.Context) {
	stmts := []string{
		`UPDATE dashcam_control_targets t
		 SET status = 'expired', last_error = COALESCE(t.last_error, 'camera stayed offline'), updated_at = now()
		 FROM dashcam_control_jobs j
		 WHERE j.id = t.job_id AND t.status = 'pending' AND j.expires_at <= now()`,
		fmt.Sprintf(`UPDATE dashcam_control_targets SET status = 'pending', updated_at = now()
		 WHERE status = 'sending' AND updated_at < now() - interval '%d seconds'`, int(sendingStale.Seconds())),
		fmt.Sprintf(`UPDATE dashcam_control_targets
		 SET status = 'failed', last_error = 'no delivery report from VSS', updated_at = now()
		 WHERE status = 'delivering' AND updated_at < now() - interval '%d seconds'`, int(deliveringStale.Seconds())),
	}
	for _, s := range stmts {
		if _, err := c.pool.Exec(ctx, s); err != nil {
			if !missingTable(err) {
				log.Printf("dashcam control: housekeeping: %v", err)
			}
			return
		}
	}
}

// voiceReport applies a VSS delivery report to its target. false = no such
// delivery (or already finished).
func (c *Control) voiceReport(ctx context.Context, r vss.VoiceReport) (bool, error) {
	status, errText := statusDone, ""
	switch {
	case r.ErrCode != 0:
		status, errText = statusFailed, fmt.Sprintf("VSS delivery error %d", r.ErrCode)
	case r.Started:
		status = statusDelivering
	}
	report, _ := json.Marshal(map[string]any{"started": r.Started, "err_code": r.ErrCode, "device_no": r.DeviceNo})
	tag, err := c.pool.Exec(ctx, `
UPDATE dashcam_control_targets
SET status = $2, last_error = NULLIF($3, ''), result = $4, updated_at = now()
WHERE session_id = $1 AND status IN ('sending', 'delivering')`, r.SessionID, status, errText, report)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

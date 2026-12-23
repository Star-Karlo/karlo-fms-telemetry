// Package commandlog serves one log of every command sent to GPS trackers and
// cameras, so a wrong setting can be traced to who changed it and when.
//
// It only reads the tables the tracker and dashcam packages write.
package commandlog

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/karlo/fms/internal/dashcam"
	"github.com/karlo/fms/internal/tracker"
)

const (
	defaultLimit = 100
	maxLimit     = 500
)

// Change is one setting a command asked for or altered.
type Change struct {
	// Karlo key; the camera's own SEGMENT.field when Karlo has no key for it.
	Key     string `json:"key" example:"report.moving_interval_s"`
	LabelEN string `json:"label_en" example:"Record interval while moving"`
	LabelID string `json:"label_id" example:"Jeda rekam saat berjalan"`
	Unit    string `json:"unit" example:"s"`
	// null when nobody asked for this change.
	Requested any `json:"requested" swaggertype:"primitive,integer" example:"60"`
	// null when never read. A tracker holding different values per network
	// gives an object, parameter ID -> value.
	Before any `json:"before" swaggertype:"primitive,integer" example:"90"`
	After  any `json:"after" swaggertype:"primitive,integer" example:"60"`
}

// Entry is one command to one device.
type Entry struct {
	ID       string `json:"id" example:"tracker-12"`
	Source   string `json:"source" enums:"tracker,dashcam"`
	DeviceID string `json:"device_id" example:"352016700082894"`
	// Trackers only.
	Model *string `json:"model" example:"FMX920"`
	// other: a text, a voice, or a listen or intercom link.
	Action string `json:"action" enums:"read,write,other"`
	Kind   string `json:"kind" example:"settings"`
	Actor  string `json:"actor" example:"fms:user:42"`
	// done: the device answered; a settings write was read back.
	Status      string  `json:"status" enums:"pending,sending,done,failed,offline,expired"`
	Error       *string `json:"error"`
	JobID       *string `json:"job_id" example:"ts_0123456789abcdef"`
	RequestedAt string  `json:"requested_at" example:"2026-12-17T06:12:25Z"`
	UpdatedAt   string  `json:"updated_at" example:"2026-12-17T06:12:38Z"`
	// The message, for a text sent to a camera.
	Text    *string  `json:"text"`
	Changes []Change `json:"changes"`
}

// Page is one page of the log.
type Page struct {
	Items []Entry `json:"items"`
	// Pass as cursor for the next page; null on the last one.
	NextCursor *string `json:"next_cursor"`
}

// Handler serves the log.
type Handler struct {
	pool *pgxpool.Pool
	auth func(*http.Request) bool
}

// NewHandler serves the log on pool. It changes nothing, so auth may accept any
// key that may read telemetry.
func NewHandler(pool *pgxpool.Pool, auth func(*http.Request) bool) *Handler {
	return &Handler{pool: pool, auth: auth}
}

// Routes registers the endpoint.
func (h *Handler) Routes(r chi.Router) { r.Get("/v1/command-log", h.list) }

// A camera writes its log row when the command is sent, so a queued command that
// was never sent (the camera stayed offline, or was refused when the job was
// made) is only in the job's own row: the third part.
const query = `
SELECT id, source, device_id, model, action, kind, actor, status, error, job_id, at, updated_at, requested, before, after
FROM (
  SELECT 'tracker-' || t.id AS id, 'tracker' AS source, t.imei AS device_id, t.model, j.kind AS action, 'settings' AS kind,
         j.actor, t.status, t.last_error AS error, j.id AS job_id, j.created_at AS at, t.updated_at,
         j.settings AS requested, t.before, t.after
  FROM tracker_setting_targets t JOIN tracker_setting_jobs j ON j.id = t.job_id
  UNION ALL
  SELECT 'dashcam-' || id, 'dashcam', device_id, NULL,
         CASE kind WHEN 'settings' THEN 'write' WHEN 'settings_read' THEN 'read' ELSE 'other' END,
         CASE kind WHEN 'settings_read' THEN 'settings' ELSE kind END,
         actor, CASE outcome WHEN 'ok' THEN 'done' ELSE outcome END, error, job_id, created_at, created_at,
         request, before, CASE kind WHEN 'settings' THEN result END
  FROM dashcam_commands
  UNION ALL
  SELECT 'dashcam-job-' || t.job_id || '-' || t.device_id, 'dashcam', t.device_id, NULL,
         CASE j.kind WHEN 'settings' THEN 'write' ELSE 'other' END, j.kind,
         j.actor, t.status, t.last_error, j.id, j.created_at, t.updated_at, j.payload, NULL, NULL
  FROM dashcam_control_targets t JOIN dashcam_control_jobs j ON j.id = t.job_id
  WHERE t.status IN ('pending', 'expired') OR (t.status = 'failed' AND t.attempts = 0)
) l
WHERE ($1 = '' OR source = $1) AND ($2 = '' OR device_id = $2)
  AND ($3 = '' OR strpos(lower(actor), lower($3)) > 0)
  AND ($4 = '' OR action = $4) AND ($5 = '' OR status = $5)
  AND ($6::timestamptz IS NULL OR at >= $6) AND ($7::timestamptz IS NULL OR at < $7)
  AND ($8::timestamptz IS NULL OR (at, id) < ($8, $9))
ORDER BY at DESC, id DESC LIMIT $10`

// list godoc
//
//	@Summary		Every command sent to trackers and cameras
//	@Description	One log for all devices, newest first: who read or changed which setting, when, the values asked for, before and after, and how it ended. Camera texts, voices, listen and intercom links are in it too. Use it to trace a wrong setting. Only commands sent through this service are here: changes made in VSS web, FOTA WEB, the Teltonika Configurator, or on the GPS server itself are not. Read only; sends nothing to any device.
//	@Tags			command log
//	@Produce		json
//	@Param			source	query		string	false	"tracker or dashcam"	Enums(tracker, dashcam)
//	@Param			device	query		string	false	"IMEI or camera id, exact"
//	@Param			actor	query		string	false	"part of who asked, any case"
//	@Param			action	query		string	false	"read, write or other"	Enums(read, write, other)
//	@Param			status	query		string	false	"how it ended"			Enums(pending, sending, done, failed, offline, expired)
//	@Param			from	query		string	false	"asked at or after this time (RFC3339)"
//	@Param			to		query		string	false	"asked before this time (RFC3339)"
//	@Param			limit	query		int		false	"rows per page (default 100, max 500)"
//	@Param			cursor	query		string	false	"next_cursor of the previous page"
//	@Success		200		{object}	commandlog.Page
//	@Failure		400		{object}	map[string]string
//	@Failure		401		{object}	map[string]string
//	@Failure		503		{object}	map[string]string
//	@Security		IngestKey
//	@Security		ServiceToken
//	@Router			/v1/command-log [get]
func (h *Handler) list(w http.ResponseWriter, r *http.Request) {
	if !h.auth(r) {
		fail(w, http.StatusUnauthorized, "missing or invalid X-Ingest-Key or service token")
		return
	}
	args, limit, err := parse(r)
	if err != nil {
		fail(w, http.StatusBadRequest, err.Error())
		return
	}
	page, err := h.page(r.Context(), args, limit)
	if err != nil {
		log.Printf("command log: %v", err)
		fail(w, http.StatusServiceUnavailable, "command log unavailable")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(page)
}

// parse turns the request into the query's first nine arguments and the page size.
func parse(r *http.Request) (args []any, limit int, err error) {
	q := r.URL.Query()
	for _, p := range []struct {
		name    string
		allowed []string
	}{
		{"source", []string{"tracker", "dashcam"}}, {"device", nil}, {"actor", nil},
		{"action", []string{"read", "write", "other"}},
		{"status", []string{"pending", "sending", "done", "failed", "offline", "expired"}},
	} {
		v := strings.TrimSpace(q.Get(p.name))
		if v != "" && p.allowed != nil && !slices.Contains(p.allowed, v) {
			return nil, 0, fmt.Errorf("%s must be one of: %s", p.name, strings.Join(p.allowed, ", "))
		}
		args = append(args, v)
	}
	for _, name := range []string{"from", "to"} {
		var at *time.Time
		if v := q.Get(name); v != "" {
			t, err := time.Parse(time.RFC3339, v)
			if err != nil {
				return nil, 0, fmt.Errorf("%s must be RFC3339, e.g. 2026-12-17T00:00:00Z", name)
			}
			at = &t
		}
		args = append(args, at)
	}
	var at *time.Time
	id := ""
	if c := q.Get("cursor"); c != "" {
		if at, id, err = readCursor(c); err != nil {
			return nil, 0, err
		}
	}
	args = append(args, at, id)
	limit = defaultLimit
	if v := q.Get("limit"); v != "" {
		if limit, err = strconv.Atoi(v); err != nil || limit < 1 || limit > maxLimit {
			return nil, 0, fmt.Errorf("limit must be 1 to %d", maxLimit)
		}
	}
	return args, limit, nil
}

func writeCursor(at time.Time, id string) *string {
	s := base64.RawURLEncoding.EncodeToString([]byte(at.UTC().Format(time.RFC3339Nano) + " " + id))
	return &s
}

func readCursor(s string) (*time.Time, string, error) {
	bad := errors.New("cursor is not one this service gave out")
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return nil, "", bad
	}
	stamp, id, ok := strings.Cut(string(b), " ")
	at, err := time.Parse(time.RFC3339Nano, stamp)
	if !ok || err != nil {
		return nil, "", bad
	}
	return &at, id, nil
}

func (h *Handler) page(ctx context.Context, args []any, limit int) (Page, error) {
	p := Page{Items: []Entry{}}
	rows, err := h.pool.Query(ctx, query, append(args, limit+1)...) // one more tells whether a page follows
	if err != nil {
		return p, err
	}
	var last time.Time
	var e Entry
	var at, updated time.Time
	var requested, before, after []byte
	_, err = pgx.ForEachRow(rows, []any{&e.ID, &e.Source, &e.DeviceID, &e.Model, &e.Action, &e.Kind, &e.Actor, &e.Status,
		&e.Error, &e.JobID, &at, &updated, &requested, &before, &after}, func() error {
		if len(p.Items) == limit {
			p.NextCursor = writeCursor(last, p.Items[limit-1].ID)
			return nil
		}
		last = at
		row := e
		row.RequestedAt, row.UpdatedAt = at.UTC().Format(time.RFC3339), updated.UTC().Format(time.RFC3339)
		row.Text, row.Changes = nil, []Change{}
		switch {
		case row.Kind == dashcam.KindText:
			var body struct {
				Content string `json:"content"`
			}
			_ = json.Unmarshal(requested, &body)
			row.Text = &body.Content
		case row.Action != "write":
		case row.Source == "tracker":
			row.Changes = trackerChanges(*row.Model, requested, before, after)
		default:
			row.Changes = cameraChanges(requested, before, after)
		}
		p.Items = append(p.Items, row)
		return nil
	})
	return p, err
}

// trackerChanges lists what was asked for, plus anything else that moved.
func trackerChanges(model string, requested, before, after []byte) []Change {
	var want map[string]any
	var old, now map[string]string
	_ = json.Unmarshal(requested, &want)
	_ = json.Unmarshal(before, &old)
	_ = json.Unmarshal(after, &now)
	out := []Change{}
	c, ok := tracker.CatalogFor(model)
	if !ok {
		return out
	}
	was, is := trackerValues(model, old), trackerValues(model, now)
	for _, e := range c.Entries {
		ch := Change{Key: e.Key, LabelEN: e.LabelEN, LabelID: e.LabelID, Unit: e.Unit,
			Requested: want[e.Key], Before: was[e.Key], After: is[e.Key]}
		if ch.Requested != nil || moved(ch) {
			out = append(out, ch)
		}
	}
	return out
}

func trackerValues(model string, params map[string]string) map[string]any {
	out := map[string]any{}
	for _, v := range tracker.ValuesOf(model, params) {
		if out[v.Key] = v.Value; v.Value == nil {
			out[v.Key] = v.Parameters
		}
	}
	return out
}

// cameraChanges does the same for a camera. Its log keeps whole segments, so
// what moved is found by comparing every field.
func cameraChanges(requested, before, after []byte) []Change {
	var body struct {
		Settings map[string]any `json:"settings"`
	}
	var old, now map[string]any
	_ = json.Unmarshal(requested, &body)
	_ = json.Unmarshal(before, &old)
	_ = json.Unmarshal(after, &now)
	want, was, is := fields(body.Settings), fields(old), fields(now)

	paths := map[string]bool{}
	for p := range want {
		paths[p] = true
	}
	if len(is) > 0 { // nothing read back says nothing about what moved
		for p := range was {
			paths[p] = true
		}
		for p := range is {
			paths[p] = true
		}
	}
	out := []Change{}
	for p := range paths {
		segment, path, _ := strings.Cut(p, ".")
		ch := Change{Key: p, LabelEN: p, LabelID: p}
		value := func(raw any) any { return raw }
		if e, ok := dashcam.EntryAt(segment, path); ok {
			ch.Key, ch.LabelEN, ch.LabelID, ch.Unit, value = e.Key, e.LabelEN, e.LabelID, e.Unit, e.Value
		}
		asked, isAsked := want[p]
		if n, ok := asked.(float64); ok { // sent to the camera as text, so compared as text
			asked = strconv.FormatFloat(n, 'f', -1, 64)
		}
		ch.Requested, ch.Before, ch.After = value(asked), value(was[p]), value(is[p])
		if isAsked || moved(ch) {
			out = append(out, ch)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

func moved(c Change) bool { return c.After != nil && !reflect.DeepEqual(c.Before, c.After) }

// fields flattens nested groups: {"DMS":{"smoke_alarm":{"delay":"300"}}} gives
// "DMS.smoke_alarm.delay": "300".
func fields(group map[string]any) map[string]any {
	out := map[string]any{}
	var walk func(prefix string, v any)
	walk = func(prefix string, v any) {
		if m, ok := v.(map[string]any); ok {
			for k, v := range m {
				walk(prefix+"."+k, v)
			}
			return
		}
		out[prefix] = v
	}
	for k, v := range group {
		walk(k, v)
	}
	return out
}

func fail(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

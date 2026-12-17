package tracker

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"

	"github.com/karlo/fms/internal/caller"
)

const (
	maxJobTrackers = 1000
	defaultJobTTL  = 24 * time.Hour
	maxJobTTL      = 7 * 24 * time.Hour
	minGatewayKey  = 32
)

// Handler serves the settings endpoints (for FMS) and the gateway endpoints
// (for the GPS server).
type Handler struct {
	queue      *Queue
	auth       func(*http.Request) (name string, ok bool)
	gatewayKey string
}

// NewHandler serves queue. auth must accept only the keys allowed to send
// commands (ingest.Handler.AuthorizedControl), never a tracker's ingest key, and
// returns the key's name for the log. gatewayKey is the GPS
// server's own secret; shorter than 32 characters turns tracker settings off.
func NewHandler(queue *Queue, auth func(*http.Request) (name string, ok bool), gatewayKey string) *Handler {
	if len(gatewayKey) < minGatewayKey {
		log.Printf("tracker settings are off: TRACKER_GATEWAY_KEY needs at least %d characters", minGatewayKey)
		gatewayKey = ""
	}
	return &Handler{queue: queue, auth: auth, gatewayKey: gatewayKey}
}

// Routes registers the endpoints.
func (h *Handler) Routes(r chi.Router) {
	r.Group(func(r chi.Router) {
		r.Use(h.requireService)
		r.Get("/v1/trackers/settings-catalog", h.catalog)
		r.Post("/v1/trackers/settings-jobs", h.createJob)
		r.Get("/v1/trackers/settings-jobs/{jobId}", h.job)
		r.Get("/v1/trackers/{imei}/settings", h.settings)
		r.Get("/v1/trackers/{imei}/settings-history", h.history)
	})
	r.Group(func(r chi.Router) {
		r.Use(h.requireGateway)
		r.Get("/v1/tracker-gateway/waiting", h.waiting)
		r.Post("/v1/tracker-gateway/claim", h.claim)
		r.Post("/v1/tracker-gateway/results", h.result)
	})
}

func (h *Handler) requireService(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		name, ok := h.auth(r)
		if !ok {
			fail(w, http.StatusUnauthorized, "tracker settings need the service key, a service token or a key that may change settings")
			return
		}
		next.ServeHTTP(w, r.WithContext(caller.With(r.Context(), name)))
	})
}

func (h *Handler) requireGateway(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if h.off(w) {
			return
		}
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("X-Gateway-Key")), []byte(h.gatewayKey)) != 1 {
			fail(w, http.StatusUnauthorized, "X-Gateway-Key is missing or wrong")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// off answers the request when no GPS server can collect commands.
func (h *Handler) off(w http.ResponseWriter) bool {
	if h.gatewayKey != "" {
		return false
	}
	fail(w, http.StatusServiceUnavailable, "tracker settings are not set up on this service (TRACKER_GATEWAY_KEY)")
	return true
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func unavailable(w http.ResponseWriter, what string, err error) {
	log.Printf("tracker settings: %s: %v", what, err)
	fail(w, http.StatusServiceUnavailable, "tracker settings are unavailable")
}

func readJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(v); err != nil {
		fail(w, http.StatusBadRequest, "the body is not valid JSON for this endpoint")
		return false
	}
	return true
}

func isIMEI(s string) bool {
	return len(s) == 15 && strings.Trim(s, "0123456789") == ""
}

// CatalogModelsResponse lists the models with a settings catalog.
type CatalogModelsResponse struct {
	Models []string `json:"models" example:"FMX920,FMB150,FMB003"`
}

// catalog godoc
//
//	@Summary		The settings catalog of a tracker model
//	@Description	The settings Karlo offers for a tracker model, under stable Karlo keys (e.g. report.moving_interval_s), with labels in English and Indonesian, type, unit, the tracker's own limits and whether it has been confirmed on a real tracker (unconfirmed settings are read-only). What a customer may choose and who may change it are business rules the caller checks. FMB920 and FMC920 share the catalog FMX920. Without model, lists the models that have a catalog. Contacts no tracker.
//	@Tags			tracker settings
//	@Produce		json
//	@Param			model	query		string	false	"tracker model, e.g. FMB920"
//	@Success		200		{object}	tracker.Catalog
//	@Failure		404		{object}	map[string]string
//	@Security		IngestKey
//	@Security		ServiceToken
//	@Router			/v1/trackers/settings-catalog [get]
func (h *Handler) catalog(w http.ResponseWriter, r *http.Request) {
	model := r.URL.Query().Get("model")
	if model == "" {
		writeJSON(w, http.StatusOK, CatalogModelsResponse{Models: CatalogModels()})
		return
	}
	c, ok := CatalogFor(model)
	if !ok {
		fail(w, http.StatusNotFound, "no settings catalog for model "+model)
		return
	}
	writeJSON(w, http.StatusOK, c)
}

// TrackerRef names one tracker and its model.
type TrackerRef struct {
	IMEI  string `json:"imei" example:"350000000000001"`
	Model string `json:"model" example:"FMB920"`
}

// JobRequest asks to read or change settings on one or more trackers.
type JobRequest struct {
	// read | write
	Kind string `json:"kind" example:"write"`
	// Who asked. Logged with the name of the key used in front, e.g. vanguard-team:budi.
	Actor string `json:"actor" example:"fms:user:42"`
	// 1 to 1000 trackers, each once.
	Trackers []TrackerRef `json:"trackers"`
	// write only: Karlo key -> value.
	Settings map[string]any `json:"settings,omitempty" swaggertype:"object"`
	// How long to wait for trackers that are not connected; default 1440 (24 h), max 10080 (7 days).
	ExpiresInMinutes int `json:"expires_in_minutes,omitempty" example:"1440"`
}

// JobAccepted is a queued job.
type JobAccepted struct {
	JobID    string `json:"job_id" example:"ts_0123456789abcdef"`
	Trackers int    `json:"trackers" example:"1"`
}

// createJob godoc
//
//	@Summary		Read or change settings on trackers (queued)
//	@Description	Queues the request and returns at once. Each tracker gets it when it is connected to the GPS server. A write reads the old values, writes, and reads again; it is done only when the tracker itself reports the new values. A tracker that already holds them is not written to. A tracker not connected before the job expires is marked expired. Requests to the same tracker run in the order they were made. Poll GET /v1/trackers/settings-jobs/{jobId}; a connected tracker usually takes under 30 seconds.
//	@Tags			tracker settings
//	@Accept			json
//	@Produce		json
//	@Param			body	body		tracker.JobRequest	true	"what to do, and on which trackers"
//	@Success		202		{object}	tracker.JobAccepted
//	@Failure		400		{object}	map[string]string
//	@Failure		401		{object}	map[string]string
//	@Failure		503		{object}	map[string]string
//	@Security		IngestKey
//	@Security		ServiceToken
//	@Router			/v1/trackers/settings-jobs [post]
func (h *Handler) createJob(w http.ResponseWriter, r *http.Request) {
	if h.off(w) {
		return
	}
	var req JobRequest
	if !readJSON(w, r, &req) {
		return
	}
	targets, ttl, problem := req.check()
	if problem != "" {
		fail(w, http.StatusBadRequest, problem)
		return
	}
	id, err := h.queue.createJob(r.Context(), req.Kind, req.Settings, caller.Actor(r.Context(), req.Actor), targets, ttl)
	if err != nil {
		unavailable(w, "create job", err)
		return
	}
	writeJSON(w, http.StatusAccepted, JobAccepted{JobID: id, Trackers: len(targets)})
}

// check validates the request. problem says what is wrong with it, or "".
func (req *JobRequest) check() (targets []newTarget, ttl time.Duration, problem string) {
	req.Actor = strings.TrimSpace(req.Actor)
	switch {
	case req.Actor == "" || len(req.Actor) > 200:
		return nil, 0, "actor is required (who asked, e.g. fms:user:42), at most 200 characters"
	case len(req.Trackers) == 0 || len(req.Trackers) > maxJobTrackers:
		return nil, 0, "trackers needs 1 to " + strconv.Itoa(maxJobTrackers) + " entries"
	case req.Kind == KindWrite && len(req.Settings) == 0:
		return nil, 0, "a write needs settings, e.g. {\"report.moving_interval_s\": 60}"
	case req.Kind == KindRead && len(req.Settings) > 0:
		return nil, 0, "a read takes no settings; it reads every setting in the catalog"
	case req.Kind != KindRead && req.Kind != KindWrite:
		return nil, 0, "kind must be read or write"
	case req.ExpiresInMinutes < 0 || req.ExpiresInMinutes > int(maxJobTTL.Minutes()):
		return nil, 0, "expires_in_minutes must be 1 to " + strconv.Itoa(int(maxJobTTL.Minutes()))
	}
	ttl = defaultJobTTL
	if req.ExpiresInMinutes > 0 {
		ttl = time.Duration(req.ExpiresInMinutes) * time.Minute
	}
	seen := map[string]bool{}
	for _, t := range req.Trackers {
		if !isIMEI(t.IMEI) || seen[t.IMEI] {
			return nil, 0, "each tracker needs a 15-digit imei, listed once: " + t.IMEI
		}
		seen[t.IMEI] = true
		c, ok := CatalogFor(t.Model)
		if !ok {
			return nil, 0, "no settings catalog for model " + strconv.Quote(t.Model) + " (tracker " + t.IMEI + ")"
		}
		n := newTarget{imei: t.IMEI, model: c.Model, params: c.parameters()}
		if req.Kind == KindWrite {
			want, err := c.toTracker(req.Settings)
			if err != nil {
				return nil, 0, err.Error()
			}
			n.want, n.params = want, paramsOf(want)
		}
		targets = append(targets, n)
	}
	return targets, ttl, ""
}

// SettingValue is one setting as the tracker reported it.
type SettingValue struct {
	Key string `json:"key" example:"report.moving_interval_s"`
	// null when the tracker holds different values per network; see parameters.
	Value any `json:"value" swaggertype:"primitive,integer" example:"60"`
	// Teltonika parameter ID -> value.
	Parameters map[string]string `json:"parameters"`
	ReadAt     string            `json:"read_at,omitempty" example:"2026-12-17T08:00:00Z"`
}

// ValuesOf turns reported parameters into settings, leaving out those the
// tracker did not report.
func ValuesOf(model string, params map[string]string) []SettingValue {
	out := []SettingValue{}
	c, ok := CatalogFor(model)
	if !ok {
		return out
	}
	for i := range c.Entries {
		e := &c.Entries[i]
		v := SettingValue{Key: e.Key, Value: e.fromTracker(params), Parameters: map[string]string{}}
		for _, id := range e.Parameters {
			if p, ok := params[strconv.Itoa(id)]; ok {
				v.Parameters[strconv.Itoa(id)] = p
			}
		}
		if len(v.Parameters) > 0 {
			out = append(out, v)
		}
	}
	return out
}

// Target is one tracker's part of a job.
type Target struct {
	JobID string `json:"job_id"`
	IMEI  string `json:"imei"`
	Model string `json:"model"`
	// read | write
	Kind  string `json:"kind"`
	Actor string `json:"actor"`
	// pending (waiting for the tracker) | sending | done | failed | expired
	Status   string  `json:"status"`
	Attempts int     `json:"attempts"`
	Error    *string `json:"error"`
	// write only: what was asked for, by Karlo key.
	Requested map[string]any `json:"requested,omitempty" swaggertype:"object"`
	// As first read, and as last read.
	Before      []SettingValue `json:"before"`
	After       []SettingValue `json:"after"`
	RequestedAt string         `json:"requested_at"`
	UpdatedAt   string         `json:"updated_at"`
}

// Job is a job and where each tracker stands.
type Job struct {
	ID        string `json:"id"`
	Kind      string `json:"kind"`
	Actor     string `json:"actor"`
	CreatedAt string `json:"created_at"`
	ExpiresAt string `json:"expires_at"`
	// Trackers per status.
	Counts  map[string]int `json:"counts"`
	Targets []Target       `json:"targets"`
}

func (h *Handler) targets(r *http.Request, where string, args ...any) ([]Target, error) {
	rows, err := h.queue.pool.Query(r.Context(), `
SELECT t.job_id, t.imei, t.model, j.kind, j.actor, t.status, t.attempts, t.last_error, j.settings, t.before, t.after, j.created_at, t.updated_at
FROM tracker_setting_targets t JOIN tracker_setting_jobs j ON j.id = t.job_id `+where, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Target, error) {
		var t Target
		var before, after map[string]string
		var created, updated time.Time
		err := row.Scan(&t.JobID, &t.IMEI, &t.Model, &t.Kind, &t.Actor, &t.Status, &t.Attempts, &t.Error, &t.Requested, &before, &after, &created, &updated)
		t.Before, t.After = ValuesOf(t.Model, before), ValuesOf(t.Model, after)
		t.RequestedAt, t.UpdatedAt = stamp(created), stamp(updated)
		return t, err
	})
}

func stamp(t time.Time) string { return t.UTC().Format(time.RFC3339) }

// job godoc
//
//	@Summary		A settings job and where each tracker stands
//	@Tags			tracker settings
//	@Produce		json
//	@Param			jobId	path		string	true	"job id"
//	@Success		200		{object}	tracker.Job
//	@Failure		404		{object}	map[string]string
//	@Failure		503		{object}	map[string]string
//	@Security		IngestKey
//	@Security		ServiceToken
//	@Router			/v1/trackers/settings-jobs/{jobId} [get]
func (h *Handler) job(w http.ResponseWriter, r *http.Request) {
	j := Job{Counts: map[string]int{}}
	var created, expires time.Time
	err := h.queue.pool.QueryRow(r.Context(), `
SELECT id, kind, actor, created_at, expires_at FROM tracker_setting_jobs WHERE id = $1`, chi.URLParam(r, "jobId")).
		Scan(&j.ID, &j.Kind, &j.Actor, &created, &expires)
	if errors.Is(err, pgx.ErrNoRows) {
		fail(w, http.StatusNotFound, "job not found")
		return
	}
	if err == nil {
		j.Targets, err = h.targets(r, `WHERE t.job_id = $1 ORDER BY t.id`, j.ID)
	}
	if err != nil {
		unavailable(w, "job", err)
		return
	}
	j.CreatedAt, j.ExpiresAt = stamp(created), stamp(expires)
	for _, t := range j.Targets {
		j.Counts[t.Status]++
	}
	writeJSON(w, http.StatusOK, j)
}

// SettingsResponse is a tracker's settings as it last reported them.
type SettingsResponse struct {
	IMEI  string `json:"imei"`
	Model string `json:"model" example:"FMX920"`
	// Empty when the tracker was never read.
	Settings []SettingValue `json:"settings"`
}

// settings godoc
//
//	@Summary		A tracker's settings, as it last reported them
//	@Description	Each setting with the time the tracker reported it. Contacts no tracker: for fresh values, queue a read with POST /v1/trackers/settings-jobs. Empty when the tracker was never read. A change made by someone else (Teltonika Configurator, FOTA WEB, SMS) shows only after the next read.
//	@Tags			tracker settings
//	@Produce		json
//	@Param			imei	path		string	true	"tracker IMEI"
//	@Success		200		{object}	tracker.SettingsResponse
//	@Failure		503		{object}	map[string]string
//	@Security		IngestKey
//	@Security		ServiceToken
//	@Router			/v1/trackers/{imei}/settings [get]
func (h *Handler) settings(w http.ResponseWriter, r *http.Request) {
	imei := chi.URLParam(r, "imei")
	model, known, err := h.queue.known(r.Context(), imei)
	if err != nil {
		unavailable(w, "settings", err)
		return
	}
	params := make(map[string]string, len(known))
	for id, k := range known {
		params[id] = k.value
	}
	out := SettingsResponse{IMEI: imei, Model: model, Settings: ValuesOf(model, params)}
	for i := range out.Settings {
		// Parameters of one setting are always read together, so any one dates it.
		for id := range out.Settings[i].Parameters {
			out.Settings[i].ReadAt = stamp(known[id].at)
		}
	}
	writeJSON(w, http.StatusOK, out)
}

// history godoc
//
//	@Summary		Who read or changed a tracker's settings
//	@Description	Every request for the tracker, newest first: who asked, what for, the values before and after, and how it ended.
//	@Tags			tracker settings
//	@Produce		json
//	@Param			imei	path		string	true	"tracker IMEI"
//	@Param			limit	query		int		false	"max rows (default 100, max 1000)"
//	@Success		200		{array}		tracker.Target
//	@Failure		503		{object}	map[string]string
//	@Security		IngestKey
//	@Security		ServiceToken
//	@Router			/v1/trackers/{imei}/settings-history [get]
func (h *Handler) history(w http.ResponseWriter, r *http.Request) {
	limit := 100
	if v, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil && v > 0 && v <= 1000 {
		limit = v
	}
	out, err := h.targets(r, `WHERE t.imei = $1 ORDER BY t.id DESC LIMIT $2`, chi.URLParam(r, "imei"), limit)
	if err != nil {
		unavailable(w, "history", err)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

// IMEIList is a list of trackers.
type IMEIList struct {
	IMEIs []string `json:"imeis"`
}

// waiting godoc
//
//	@Summary		Trackers with a command waiting (GPS server only)
//	@Description	The GPS server asks every few seconds, then claims the commands of the trackers connected to it.
//	@Tags			tracker gateway
//	@Produce		json
//	@Success		200	{object}	tracker.IMEIList
//	@Failure		401	{object}	map[string]string
//	@Failure		503	{object}	map[string]string
//	@Security		GatewayKey
//	@Router			/v1/tracker-gateway/waiting [get]
func (h *Handler) waiting(w http.ResponseWriter, r *http.Request) {
	imeis, err := h.queue.waiting(r.Context())
	if err != nil {
		unavailable(w, "waiting", err)
		return
	}
	writeJSON(w, http.StatusOK, IMEIList{IMEIs: imeis})
}

// ClaimResponse is the commands handed out.
type ClaimResponse struct {
	Commands []Command `json:"commands"`
}

// claim godoc
//
//	@Summary		Take the next command of each tracker (GPS server only)
//	@Description	At most one command per tracker. Every command must be reported with POST /v1/tracker-gateway/results within 3 minutes, or it goes back in the queue.
//	@Tags			tracker gateway
//	@Accept			json
//	@Produce		json
//	@Param			body	body		tracker.IMEIList	true	"trackers connected now, at most 1000"
//	@Success		200		{object}	tracker.ClaimResponse
//	@Failure		400		{object}	map[string]string
//	@Failure		401		{object}	map[string]string
//	@Failure		503		{object}	map[string]string
//	@Security		GatewayKey
//	@Router			/v1/tracker-gateway/claim [post]
func (h *Handler) claim(w http.ResponseWriter, r *http.Request) {
	var req IMEIList
	if !readJSON(w, r, &req) {
		return
	}
	if len(req.IMEIs) > maxJobTrackers {
		fail(w, http.StatusBadRequest, "at most 1000 imeis")
		return
	}
	commands, err := h.queue.claim(r.Context(), req.IMEIs)
	if err != nil {
		unavailable(w, "claim", err)
		return
	}
	writeJSON(w, http.StatusOK, ClaimResponse{Commands: commands})
}

// CommandResult is what one command did.
type CommandResult struct {
	ID string `json:"id"`
	// replied | not_connected | busy | no_reply | refused
	Result string `json:"result" example:"replied"`
	// The tracker's answer, or why the GPS server refused.
	Reply string `json:"reply" example:"Param ID:10050 Value:60"`
}

// ResultResponse carries the next command for the same tracker, if any.
type ResultResponse struct {
	Next *Command `json:"next"`
}

// result godoc
//
//	@Summary		Report what a command did (GPS server only)
//	@Description	The answer may hold the next command for the same tracker (a write is three commands). next is null when there is none.
//	@Tags			tracker gateway
//	@Accept			json
//	@Produce		json
//	@Param			body	body		tracker.CommandResult	true	"the result"
//	@Success		200		{object}	tracker.ResultResponse
//	@Failure		400		{object}	map[string]string
//	@Failure		401		{object}	map[string]string
//	@Failure		410		{object}	map[string]string	"reported before, or too late"
//	@Failure		503		{object}	map[string]string
//	@Security		GatewayKey
//	@Router			/v1/tracker-gateway/results [post]
func (h *Handler) result(w http.ResponseWriter, r *http.Request) {
	var req CommandResult
	if !readJSON(w, r, &req) {
		return
	}
	switch req.Result {
	case resultReplied, resultNotConnected, resultBusy, resultNoReply, resultRefused:
	default:
		fail(w, http.StatusBadRequest, "result must be replied, not_connected, busy, no_reply or refused")
		return
	}
	next, err := h.queue.settle(r.Context(), req.ID, req.Result, req.Reply)
	if errors.Is(err, errStale) {
		fail(w, http.StatusGone, err.Error())
		return
	}
	if err != nil {
		unavailable(w, "result", err)
		return
	}
	writeJSON(w, http.StatusOK, ResultResponse{Next: next})
}

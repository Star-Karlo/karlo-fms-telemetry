package dashcam

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/karlo/fms/internal/vss"
)

func (h *Handler) catalogRoutes(r chi.Router) {
	g := h.controlGated
	r.Get("/v1/dashcams/settings-catalog", g(h.catalogByModel))
	r.Get("/v1/dashcams/{deviceId}/settings-catalog", g(h.catalogOfDevice))
	r.Get("/v1/dashcams/{deviceId}/settings/values", g(h.getSettingValues))
	r.Put("/v1/dashcams/{deviceId}/settings/values", g(h.putSettingValues))
}

// modelCache remembers each camera's model: VSS's device list is
// rate-limited, and a camera's model does not change.
type modelCache struct {
	mu sync.Mutex
	m  map[string]modelHit
}

type modelHit struct {
	model string
	at    time.Time
}

const modelTTL = time.Hour

var errUnknownDevice = errors.New("unknown device")

// deviceModel returns the device type VSS reports for a camera.
func (h *Handler) deviceModel(ctx context.Context, deviceID string) (string, error) {
	h.models.mu.Lock()
	hit, ok := h.models.m[deviceID]
	h.models.mu.Unlock()
	if ok && time.Since(hit.at) < modelTTL {
		return hit.model, nil
	}
	devices, err := h.vss.ListDevices(ctx, deviceID)
	if err != nil {
		return "", err
	}
	for _, d := range devices {
		if d.DeviceNo == deviceID {
			h.models.mu.Lock()
			if h.models.m == nil {
				h.models.m = map[string]modelHit{}
			}
			h.models.m[deviceID] = modelHit{model: d.DeviceType, at: time.Now()}
			h.models.mu.Unlock()
			return d.DeviceType, nil
		}
	}
	return "", errUnknownDevice
}

// deviceCatalog resolves a camera's catalog, answering the request itself
// when there is none.
func (h *Handler) deviceCatalog(w http.ResponseWriter, r *http.Request, deviceID string) (*Catalog, bool) {
	model, err := h.deviceModel(r.Context(), deviceID)
	if errors.Is(err, errUnknownDevice) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "VSS has no device " + deviceID})
		return nil, false
	}
	if err != nil {
		h.fail(w, err)
		return nil, false
	}
	c, ok := CatalogFor(model)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "no settings catalog for model " + model +
			"; its settings can be read through /settings but not changed by key"})
		return nil, false
	}
	return c, true
}

// CatalogModelsResponse lists the models with a settings catalog.
type CatalogModelsResponse struct {
	Models []string `json:"models"`
}

// catalogByModel godoc
//
//	@Summary		The settings catalog of a camera model
//	@Description	Lists the settings Karlo offers for a camera model, under stable Karlo keys (e.g. dms.smoking.interval_s), with labels in English and Indonesian, type, unit, range or options, level (basic: client admins; advanced: Karlo staff; who may use which level is decided by master data) and whether it is confirmed (unconfirmed settings are read-only). Without model, lists the models that have a catalog. Does not contact any camera.
//	@Tags			dashcam settings catalog
//	@Produce		json
//	@Param			model	query	string	false	"device type as VSS reports it, e.g. MC30-01"
//	@Success		200	{object}	dashcam.Catalog
//	@Failure		404	{object}	map[string]string
//	@Security	IngestKey
//	@Security	ServiceToken
//	@Router			/v1/dashcams/settings-catalog [get]
func (h *Handler) catalogByModel(w http.ResponseWriter, r *http.Request) {
	model := strings.TrimSpace(r.URL.Query().Get("model"))
	if model == "" {
		writeJSON(w, http.StatusOK, CatalogModelsResponse{Models: CatalogModels()})
		return
	}
	c, ok := CatalogFor(model)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "no settings catalog for model " + model})
		return
	}
	writeJSON(w, http.StatusOK, c)
}

// catalogOfDevice godoc
//
//	@Summary		The settings catalog of one camera
//	@Description	The catalog of the camera's model (see GET /v1/dashcams/settings-catalog). The model is looked up in VSS and remembered for an hour. 404 when VSS does not know the camera or its model has no catalog.
//	@Tags			dashcam settings catalog
//	@Produce		json
//	@Param			deviceId	path	string	true	"VSS device id"
//	@Success		200	{object}	dashcam.Catalog
//	@Failure		404	{object}	map[string]string
//	@Failure		502	{object}	map[string]string
//	@Security	IngestKey
//	@Security	ServiceToken
//	@Router			/v1/dashcams/{deviceId}/settings-catalog [get]
func (h *Handler) catalogOfDevice(w http.ResponseWriter, r *http.Request) {
	if c, ok := h.deviceCatalog(w, r, chi.URLParam(r, "deviceId")); ok {
		writeJSON(w, http.StatusOK, c)
	}
}

// SettingValuesResponse is a camera's catalog settings, by Karlo key.
type SettingValuesResponse struct {
	DeviceID string `json:"device_id"`
	Model    string `json:"model"`
	// Offline: the camera is not connected to VSS; nothing was read.
	Offline bool           `json:"offline"`
	Values  map[string]any `json:"values,omitempty" swaggertype:"object"`
	// Missing: keys the camera did not report, or reported in a form that
	// does not fit the catalog, with the reason.
	Missing map[string]string `json:"missing,omitempty"`
}

// selectEntries picks the entries named in keys (comma-separated), or all.
func selectEntries(c *Catalog, keys string) ([]*CatalogEntry, error) {
	var out []*CatalogEntry
	if strings.TrimSpace(keys) == "" {
		for i := range c.Entries {
			out = append(out, &c.Entries[i])
		}
		return out, nil
	}
	for _, k := range strings.Split(keys, ",") {
		k = strings.TrimSpace(k)
		if k == "" {
			continue
		}
		if strings.HasSuffix(k, ".*") { // a whole group, e.g. dms.smoking.*
			prefix := strings.TrimSuffix(k, "*")
			n := len(out)
			for i := range c.Entries {
				if strings.HasPrefix(c.Entries[i].Key, prefix) {
					out = append(out, &c.Entries[i])
				}
			}
			if len(out) == n {
				return nil, errors.New("no catalog keys start with " + prefix)
			}
			continue
		}
		e, ok := c.Entry(k)
		if !ok {
			return nil, errors.New(k + " is not in the " + c.Model + " settings catalog")
		}
		out = append(out, e)
	}
	return out, nil
}

// getSettingValues godoc
//
//	@Summary		Read a camera's settings by Karlo key
//	@Description	Reads, live from the camera, the segments the catalog's settings live in and returns each setting under its Karlo key, typed (true/false, numbers). keys limits the answer: comma-separated keys, or a group with .* (e.g. dms.smoking.*). The camera must be online: an offline camera answers offline=true. Logged in the camera's command log.
//	@Tags			dashcam settings catalog
//	@Produce		json
//	@Param			deviceId	path	string	true	"VSS device id"
//	@Param			actor		query	string	true	"who asked, e.g. fms:user:42"
//	@Param			keys		query	string	false	"comma-separated keys or groups (dms.smoking.*); default all"
//	@Success		200	{object}	dashcam.SettingValuesResponse
//	@Failure		400	{object}	map[string]string
//	@Failure		404	{object}	map[string]string
//	@Failure		502	{object}	map[string]string
//	@Security	IngestKey
//	@Security	ServiceToken
//	@Router			/v1/dashcams/{deviceId}/settings/values [get]
func (h *Handler) getSettingValues(w http.ResponseWriter, r *http.Request) {
	deviceID := chi.URLParam(r, "deviceId")
	actor, ok := actorOf(w, r, r.URL.Query().Get("actor"))
	if !ok {
		return
	}
	c, ok := h.deviceCatalog(w, r, deviceID)
	if !ok {
		return
	}
	entries, err := selectEntries(c, r.URL.Query().Get("keys"))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	segs := segmentsOf(entries)
	got, err := h.vss.GetSettings(r.Context(), deviceID, segs)
	var ae *vss.APIError
	offline := errors.As(err, &ae) && ae.Offline()
	h.ctl.audit(r.Context(), auditRow{device: deviceID, kind: "settings_read", actor: actor,
		request: map[string]any{"segments": segs, "catalog_keys": len(entries)}, result: got, err: err, offline: offline})
	if offline {
		writeJSON(w, http.StatusOK, SettingValuesResponse{DeviceID: deviceID, Model: c.Model, Offline: true})
		return
	}
	if err != nil {
		h.fail(w, err)
		return
	}
	values, missing := valuesFrom(entries, got)
	writeJSON(w, http.StatusOK, SettingValuesResponse{DeviceID: deviceID, Model: c.Model, Values: values, Missing: missing})
}

// PutSettingValuesRequest changes settings by Karlo key.
type PutSettingValuesRequest struct {
	Actor string `json:"actor" example:"fms:user:42"`
	// Karlo key -> value, e.g. {"dms.smoking.interval_s": 300, "dms.smoking.voice_warning": true}.
	Values map[string]any `json:"values" swaggertype:"object"`
}

// PutSettingValuesResponse is the written settings before and after, by key.
type PutSettingValuesResponse struct {
	DeviceID string `json:"device_id"`
	Model    string `json:"model"`
	Applied  bool   `json:"applied"`
	// Offline: the camera is not connected to VSS; nothing was changed.
	Offline bool           `json:"offline"`
	Before  map[string]any `json:"before,omitempty" swaggertype:"object"`
	After   map[string]any `json:"after,omitempty" swaggertype:"object"`
}

// putSettingValues godoc
//
//	@Summary		Change a camera's settings by Karlo key, now
//	@Description	Each key must be in the camera model's catalog and confirmed (403 otherwise), and each value must fit the entry's type and range or options (400 otherwise). The values are turned into the camera's own fields, laid over the segments as the camera just reported them and written as whole segments, like PUT /settings. This endpoint is governed by the catalog, not by VSS_SETTINGS_WRITABLE. Who may change which level is for the caller (master data) to check. The camera must be online: an offline camera answers applied=false, offline=true. Logged in the camera's command log with the before and after segments.
//	@Tags			dashcam settings catalog
//	@Accept			json
//	@Produce		json
//	@Param			deviceId	path	string							true	"VSS device id"
//	@Param			body		body	dashcam.PutSettingValuesRequest	true	"settings to change, by Karlo key"
//	@Success		200	{object}	dashcam.PutSettingValuesResponse
//	@Failure		400	{object}	map[string]string
//	@Failure		403	{object}	map[string]string
//	@Failure		404	{object}	map[string]string
//	@Failure		502	{object}	map[string]string
//	@Failure		503	{object}	map[string]string
//	@Security	IngestKey
//	@Security	ServiceToken
//	@Router			/v1/dashcams/{deviceId}/settings/values [put]
func (h *Handler) putSettingValues(w http.ResponseWriter, r *http.Request) {
	deviceID := chi.URLParam(r, "deviceId")
	var req PutSettingValuesRequest
	dec := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
	dec.UseNumber()
	if err := dec.Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "body must be JSON: {actor, values}"})
		return
	}
	actor, ok := actorOf(w, r, req.Actor)
	if !ok {
		return
	}
	c, ok := h.deviceCatalog(w, r, deviceID)
	if !ok {
		return
	}
	changes, err := c.changesFor(req.Values)
	if err != nil {
		badPayload(w, err)
		return
	}
	if !h.needDB(w) {
		return
	}
	keys := make([]string, 0, len(req.Values))
	for k := range req.Values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	entries := make([]*CatalogEntry, len(keys))
	for i, k := range keys {
		entries[i], _ = c.Entry(k)
	}
	o := h.ctl.execute(r.Context(), KindSettings, Payload{Settings: changes}, deviceID, actor, "", "")
	if o.offline() {
		writeJSON(w, http.StatusOK, PutSettingValuesResponse{DeviceID: deviceID, Model: c.Model, Offline: true})
		return
	}
	if errors.Is(o.err, errBadChange) {
		// The values fit the catalog, so the catalog names a field this
		// camera did not report: the catalog and the camera disagree.
		writeJSON(w, http.StatusConflict, map[string]string{"error": o.err.Error()})
		return
	}
	if o.err != nil {
		h.fail(w, o.err)
		return
	}
	before, _ := valuesFrom(entries, o.before)
	afterSegs, _ := o.result.(map[string]json.RawMessage)
	after, _ := valuesFrom(entries, afterSegs)
	writeJSON(w, http.StatusOK, PutSettingValuesResponse{DeviceID: deviceID, Model: c.Model, Applied: true, Before: before, After: after})
}

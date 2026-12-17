package dashcam

import (
	"archive/tar"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/karlo/fms/internal/vss"
)

// Alert voice packages replace the voices a camera speaks on its own alerts
// (phone call, smoking, ...) with Karlo's recordings. Telemetry stores the
// package on VSS as CustomVoice.tar and creates a VSS delivery task; VSS sends
// it to each camera, retrying an offline one until the delivery expires.
//
// What goes inside the .tar (which file is which alert, the audio format) is
// Howen's to define and not documented; telemetry checks only that it is a
// readable tar with files in it, and lists them back.
//
// Not the same as the voice files (/v1/dashcams/voice-files): those are
// recordings the platform tells a camera to play; these change what the
// camera says by itself.

const (
	// KindAlertVoice is the command log kind for one camera in a delivery.
	KindAlertVoice = "alert_voice_package"

	maxAlertVoiceUpload    = 20 << 20
	maxAlertVoiceDevices   = 500
	defaultDeliveryExpires = 72 * time.Hour
	maxDeliveryExpires     = 30 * 24 * time.Hour
	defaultDeliveryRetries = 3
	maxDeliveryRetries     = 10
)

func (h *Handler) alertVoiceRoutes(r chi.Router) {
	g := h.controlGated
	r.Get("/v1/dashcams/alert-voice-packages", g(h.listAlertVoicePackages))
	r.Post("/v1/dashcams/alert-voice-packages", g(h.uploadAlertVoicePackage))
	r.Delete("/v1/dashcams/alert-voice-packages/{packageId}", g(h.deleteAlertVoicePackage))
	r.Post("/v1/dashcams/alert-voice-packages/{packageId}/deliveries", g(h.deliverAlertVoicePackage))
	r.Get("/v1/dashcams/alert-voice-deliveries", g(h.listAlertVoiceDeliveries))
	r.Get("/v1/dashcams/alert-voice-deliveries/{deliveryId}", g(h.alertVoiceDelivery))
	r.Delete("/v1/dashcams/alert-voice-deliveries/{deliveryId}", g(h.deleteAlertVoiceDelivery))
}

// AlertVoicePackage is one package stored on VSS. created_at is VSS's local
// time as VSS prints it.
type AlertVoicePackage struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	FileName  string `json:"file_name"`
	CreatedBy string `json:"created_by"`
	CreatedAt string `json:"created_at"`
}

// AlertVoiceUploaded is a stored package and the files found inside it.
type AlertVoiceUploaded struct {
	AlertVoicePackage
	SizeBytes int              `json:"size_bytes"`
	Files     []AlertVoiceFile `json:"files"`
}

// AlertVoiceFile is one file inside the uploaded .tar.
type AlertVoiceFile struct {
	Name      string `json:"name"`
	SizeBytes int64  `json:"size_bytes"`
}

// DeliverAlertVoiceRequest sends a package to cameras.
type DeliverAlertVoiceRequest struct {
	Actor     string   `json:"actor" example:"fms:user:42"`
	DeviceIDs []string `json:"device_ids" example:"2595003744"`
	// How long VSS keeps trying an offline camera. Default 72, at most 720.
	ExpiresInHours int `json:"expires_in_hours,omitempty" example:"72"`
	// Failed attempts per camera before VSS gives up. Default 3, at most 10.
	Retries int `json:"retries,omitempty" example:"3"`
}

// AlertVoiceDelivery is one delivery task on VSS. expires_at and created_at
// are VSS's local time as VSS prints it.
type AlertVoiceDelivery struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	PackageID string `json:"package_id"`
	// sending | paused, as VSS keeps it.
	State     string `json:"state"`
	Retries   int    `json:"retries"`
	ExpiresAt string `json:"expires_at"`
	CreatedAt string `json:"created_at"`
}

// AlertVoiceDeliveryCreated is a new delivery and the cameras in it.
type AlertVoiceDeliveryCreated struct {
	AlertVoiceDelivery
	DeviceIDs []string `json:"device_ids"`
}

// AlertVoiceDeliveryStatus is one delivery with each camera's progress.
type AlertVoiceDeliveryStatus struct {
	AlertVoiceDelivery
	// Each camera's progress as VSS reports it; VSS's own fields, passed through.
	Devices json.RawMessage `json:"devices" swaggertype:"array,object"`
}

func packageDTO(p vss.DevicePackage) AlertVoicePackage {
	return AlertVoicePackage{ID: p.ID, Name: p.Name, FileName: p.FileName, CreatedBy: p.CreatedBy, CreatedAt: p.CreatedAt}
}

func deliveryDTO(t vss.PackageTask) AlertVoiceDelivery {
	state := "paused"
	if t.State == 1 {
		state = "sending"
	}
	return AlertVoiceDelivery{ID: t.ID, Name: t.Name, PackageID: t.PackageID, State: state,
		Retries: t.Retries, ExpiresAt: t.ExpiresAt, CreatedAt: t.CreatedAt}
}

// tarFiles lists the regular files in a .tar, or says why it is not one.
func tarFiles(body []byte) ([]AlertVoiceFile, error) {
	tr := tar.NewReader(bytes.NewReader(body))
	var out []AlertVoiceFile
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, errors.New("not a readable .tar: " + err.Error())
		}
		if hdr.Typeflag == tar.TypeReg {
			out = append(out, AlertVoiceFile{Name: hdr.Name, SizeBytes: hdr.Size})
		}
	}
	if len(out) == 0 {
		return nil, errors.New("the .tar has no files in it")
	}
	return out, nil
}

// findPackage returns the package with exactly this name.
func (h *Handler) findPackage(r *http.Request, name string) (vss.DevicePackage, bool, error) {
	pkgs, err := h.vss.DevicePackages(r.Context(), name)
	if err != nil {
		return vss.DevicePackage{}, false, err
	}
	for _, p := range pkgs {
		if p.Name == name {
			return p, true, nil
		}
	}
	return vss.DevicePackage{}, false, nil
}

// listAlertVoicePackages godoc
//
//	@Summary		Alert voice packages stored on VSS
//	@Description	The CustomVoice.tar packages uploaded for cameras. A package changes the voice a camera speaks on its own alerts (phone call, smoking, ...); see POST /v1/dashcams/alert-voice-packages.
//	@Tags			dashcam alert voice
//	@Produce		json
//	@Success		200	{array}		dashcam.AlertVoicePackage
//	@Failure		502	{object}	map[string]string
//	@Security	IngestKey
//	@Security	ServiceToken
//	@Router			/v1/dashcams/alert-voice-packages [get]
func (h *Handler) listAlertVoicePackages(w http.ResponseWriter, r *http.Request) {
	pkgs, err := h.vss.DevicePackages(r.Context(), "")
	if err != nil {
		h.fail(w, err)
		return
	}
	out := make([]AlertVoicePackage, 0, len(pkgs))
	for _, p := range pkgs {
		out = append(out, packageDTO(p))
	}
	writeJSON(w, http.StatusOK, out)
}

// uploadAlertVoicePackage godoc
//
//	@Summary		Upload an alert voice package
//	@Description	Stores a .tar of voice files on VSS, as CustomVoice.tar (the name the camera looks for), whatever the uploaded file is called. Sent to cameras with POST /v1/dashcams/alert-voice-packages/{packageId}/deliveries, it replaces the voices the camera speaks on its own alerts (MC30 manual §6.2.8, "customized voice package").
//	@Description
//	@Description	Which file inside is which alert, and the audio format, are Howen's to define: get the stock package or file list from Howen first. Telemetry checks only that the .tar is readable and has files in it, and answers with the files it found. Uploading touches no camera. At most 20 MB; the name must be unique.
//	@Tags			dashcam alert voice
//	@Accept			multipart/form-data
//	@Produce		json
//	@Param			file	formData	file	true	"the voice package (.tar)"
//	@Param			name	formData	string	true	"a unique name people will recognise, e.g. Karlo Bahasa v1"
//	@Param			actor	formData	string	true	"who asked, e.g. fms:user:42"
//	@Success		201	{object}	dashcam.AlertVoiceUploaded
//	@Failure		400	{object}	map[string]string
//	@Failure		409	{object}	map[string]string	"a package with this name exists"
//	@Failure		502	{object}	map[string]string
//	@Security	IngestKey
//	@Security	ServiceToken
//	@Router			/v1/dashcams/alert-voice-packages [post]
func (h *Handler) uploadAlertVoicePackage(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxAlertVoiceUpload+1<<20)
	if err := r.ParseMultipartForm(maxAlertVoiceUpload); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "multipart form with file, name, actor; at most 20 MB"})
		return
	}
	actor, ok := actorOf(w, r, r.FormValue("actor"))
	if !ok {
		return
	}
	name := strings.TrimSpace(r.FormValue("name"))
	f, hdr, err := r.FormFile("file")
	if err != nil || name == "" || len(name) > 128 || !strings.EqualFold(filepath.Ext(hdr.Filename), ".tar") {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "file (.tar) and name (at most 128 characters) are required"})
		return
	}
	defer f.Close()
	body, err := io.ReadAll(io.LimitReader(f, maxAlertVoiceUpload+1))
	if err != nil || len(body) == 0 || len(body) > maxAlertVoiceUpload {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "the file is empty or over 20 MB"})
		return
	}
	files, err := tarFiles(body)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if _, exists, err := h.findPackage(r, name); err != nil {
		h.fail(w, err)
		return
	} else if exists {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "a package named " + name + " exists; pick another name"})
		return
	}
	if err := h.vss.AddDevicePackage(r.Context(), name, vss.CustomVoiceFileName, body); err != nil {
		h.fail(w, err)
		return
	}
	p, found, err := h.findPackage(r, name)
	if err != nil {
		h.fail(w, err)
		return
	}
	if !found {
		log.Printf("dashcam alert voice: package %q uploaded by %s but VSS does not list it", name, actor)
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": "VSS accepted the package but does not list it; check VSS web"})
		return
	}
	log.Printf("dashcam alert voice: package %s (%q, %d bytes, %d files) uploaded by %s", p.ID, name, len(body), len(files), actor)
	writeJSON(w, http.StatusCreated, AlertVoiceUploaded{AlertVoicePackage: packageDTO(p), SizeBytes: len(body), Files: files})
}

// deleteAlertVoicePackage godoc
//
//	@Summary		Delete an alert voice package from VSS
//	@Description	Removes the stored package. Cameras that already received it keep their voices.
//	@Tags			dashcam alert voice
//	@Produce		json
//	@Param			packageId	path	string	true	"package id"
//	@Param			actor		query	string	true	"who asked, e.g. fms:user:42"
//	@Success		204
//	@Failure		400	{object}	map[string]string
//	@Failure		502	{object}	map[string]string
//	@Security	IngestKey
//	@Security	ServiceToken
//	@Router			/v1/dashcams/alert-voice-packages/{packageId} [delete]
func (h *Handler) deleteAlertVoicePackage(w http.ResponseWriter, r *http.Request) {
	actor, ok := actorOf(w, r, r.URL.Query().Get("actor"))
	if !ok {
		return
	}
	id := chi.URLParam(r, "packageId")
	if err := h.vss.DeleteDevicePackage(r.Context(), id); err != nil {
		h.fail(w, err)
		return
	}
	log.Printf("dashcam alert voice: package %s deleted by %s", id, actor)
	w.WriteHeader(http.StatusNoContent)
}

// deliverAlertVoicePackage godoc
//
//	@Summary		Send an alert voice package to cameras
//	@Description	Creates a VSS delivery task: VSS sends the package to each camera, now if it is online, otherwise when it next connects, until the delivery expires. Once a camera has it, its own alerts speak the package's voices. Each camera is written to its command log (kind alert_voice_package).
//	@Description
//	@Description	Try one camera first: a package the camera does not understand can leave its alerts silent or wrong, and the way back is the stock package from Howen. device_ids must be listed one by one (at most 500); there is no "all cameras".
//	@Tags			dashcam alert voice
//	@Accept			json
//	@Produce		json
//	@Param			packageId	path	string							true	"package id"
//	@Param			body		body	dashcam.DeliverAlertVoiceRequest	true	"cameras and retry window"
//	@Success		201	{object}	dashcam.AlertVoiceDeliveryCreated
//	@Failure		400	{object}	map[string]string
//	@Failure		404	{object}	map[string]string	"no such package"
//	@Failure		502	{object}	map[string]string
//	@Failure		503	{object}	map[string]string	"no database to record it"
//	@Security	IngestKey
//	@Security	ServiceToken
//	@Router			/v1/dashcams/alert-voice-packages/{packageId}/deliveries [post]
func (h *Handler) deliverAlertVoicePackage(w http.ResponseWriter, r *http.Request) {
	var req DeliverAlertVoiceRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 256<<10)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "body must be JSON: actor, device_ids, expires_in_hours, retries"})
		return
	}
	actor, ok := actorOf(w, r, req.Actor)
	if !ok {
		return
	}
	devices := make([]string, 0, len(req.DeviceIDs))
	for _, d := range req.DeviceIDs {
		if d = strings.TrimSpace(d); d != "" && !slices.Contains(devices, d) {
			devices = append(devices, d)
		}
	}
	expires, retries := defaultDeliveryExpires, defaultDeliveryRetries
	if req.ExpiresInHours != 0 {
		expires = time.Duration(req.ExpiresInHours) * time.Hour
	}
	if req.Retries != 0 {
		retries = req.Retries
	}
	switch {
	case len(devices) == 0 || len(devices) > maxAlertVoiceDevices:
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "device_ids: list 1 to 500 cameras"})
		return
	case expires <= 0 || expires > maxDeliveryExpires:
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "expires_in_hours: 1 to 720"})
		return
	case retries <= 0 || retries > maxDeliveryRetries:
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "retries: 1 to 10"})
		return
	}
	if !h.needDB(w) {
		return
	}
	packageID := chi.URLParam(r, "packageId")
	pkgs, err := h.vss.DevicePackages(r.Context(), "")
	if err != nil {
		h.fail(w, err)
		return
	}
	i := slices.IndexFunc(pkgs, func(p vss.DevicePackage) bool { return p.ID == packageID })
	if i < 0 {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "no alert voice package " + packageID})
		return
	}
	pkg := pkgs[i]
	known, err := h.vss.ListDevices(r.Context(), "")
	if err != nil {
		h.fail(w, err)
		return
	}
	var unknown []string
	for _, d := range devices {
		if !slices.ContainsFunc(known, func(k vss.Device) bool { return k.DeviceNo == d }) {
			unknown = append(unknown, d)
		}
	}
	if len(unknown) > 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "VSS does not know these cameras: " + strings.Join(unknown, ", ")})
		return
	}

	name := randomID("karlo-av-", 6)
	request := map[string]any{"package_id": pkg.ID, "package_name": pkg.Name, "delivery": name,
		"expires_in_hours": int(expires / time.Hour), "retries": retries}
	sendErr := h.vss.AddPackageTask(r.Context(), pkg.ID, name, time.Now().Add(expires), retries, devices)
	var task vss.PackageTask
	if sendErr == nil {
		tasks, err := h.vss.PackageTasks(r.Context(), name)
		if err == nil {
			if j := slices.IndexFunc(tasks, func(t vss.PackageTask) bool { return t.Name == name }); j >= 0 {
				task = tasks[j]
			}
		}
		request["delivery_id"] = task.ID
	}
	for _, d := range devices {
		h.ctl.audit(r.Context(), auditRow{device: d, kind: KindAlertVoice, actor: actor, request: request, err: sendErr})
	}
	if sendErr != nil {
		h.fail(w, sendErr)
		return
	}
	log.Printf("dashcam alert voice: package %s sent to %d cameras as %s (task %s) by %s", pkg.ID, len(devices), name, task.ID, actor)
	if task.ID == "" {
		task = vss.PackageTask{Name: name, PackageID: pkg.ID, State: 1, Retries: retries}
	}
	writeJSON(w, http.StatusCreated, AlertVoiceDeliveryCreated{AlertVoiceDelivery: deliveryDTO(task), DeviceIDs: devices})
}

// listAlertVoiceDeliveries godoc
//
//	@Summary		Alert voice deliveries on VSS
//	@Tags			dashcam alert voice
//	@Produce		json
//	@Success		200	{array}		dashcam.AlertVoiceDelivery
//	@Failure		502	{object}	map[string]string
//	@Security	IngestKey
//	@Security	ServiceToken
//	@Router			/v1/dashcams/alert-voice-deliveries [get]
func (h *Handler) listAlertVoiceDeliveries(w http.ResponseWriter, r *http.Request) {
	tasks, err := h.vss.PackageTasks(r.Context(), "")
	if err != nil {
		h.fail(w, err)
		return
	}
	out := make([]AlertVoiceDelivery, 0, len(tasks))
	for _, t := range tasks {
		out = append(out, deliveryDTO(t))
	}
	writeJSON(w, http.StatusOK, out)
}

// alertVoiceDelivery godoc
//
//	@Summary		One alert voice delivery, with each camera's progress
//	@Description	devices is VSS's own per-camera progress, passed through as VSS reports it.
//	@Tags			dashcam alert voice
//	@Produce		json
//	@Param			deliveryId	path	string	true	"delivery id"
//	@Success		200	{object}	dashcam.AlertVoiceDeliveryStatus
//	@Failure		404	{object}	map[string]string
//	@Failure		502	{object}	map[string]string
//	@Security	IngestKey
//	@Security	ServiceToken
//	@Router			/v1/dashcams/alert-voice-deliveries/{deliveryId} [get]
func (h *Handler) alertVoiceDelivery(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "deliveryId")
	tasks, err := h.vss.PackageTasks(r.Context(), "")
	if err != nil {
		h.fail(w, err)
		return
	}
	i := slices.IndexFunc(tasks, func(t vss.PackageTask) bool { return t.ID == id })
	if i < 0 {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "no alert voice delivery " + id})
		return
	}
	devices, err := h.vss.PackageTaskDevices(r.Context(), id)
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, AlertVoiceDeliveryStatus{AlertVoiceDelivery: deliveryDTO(tasks[i]), Devices: devices})
}

// deleteAlertVoiceDelivery godoc
//
//	@Summary		Stop and remove an alert voice delivery
//	@Description	Cameras that already received the package keep it; the rest no longer get it.
//	@Tags			dashcam alert voice
//	@Produce		json
//	@Param			deliveryId	path	string	true	"delivery id"
//	@Param			actor		query	string	true	"who asked, e.g. fms:user:42"
//	@Success		204
//	@Failure		400	{object}	map[string]string
//	@Failure		502	{object}	map[string]string
//	@Security	IngestKey
//	@Security	ServiceToken
//	@Router			/v1/dashcams/alert-voice-deliveries/{deliveryId} [delete]
func (h *Handler) deleteAlertVoiceDelivery(w http.ResponseWriter, r *http.Request) {
	actor, ok := actorOf(w, r, r.URL.Query().Get("actor"))
	if !ok {
		return
	}
	id := chi.URLParam(r, "deliveryId")
	if err := h.vss.DeletePackageTask(r.Context(), id); err != nil {
		h.fail(w, err)
		return
	}
	log.Printf("dashcam alert voice: delivery %s deleted by %s", id, actor)
	w.WriteHeader(http.StatusNoContent)
}

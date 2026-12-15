package vss

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"strconv"
	"strings"
	"time"
)

// Device file packages: VSS web's "Device File Package Distribution" (VSS
// manual §2.7.4.2–3). A package is a .tar VSS stores and later sends to
// cameras through a task; VSS retries a camera that is offline until the task
// expires. The camera decides what the files mean. For the MC30 a package
// named CustomVoice.tar replaces the voices the camera speaks on its own
// alerts (MC30 manual §6.2.8, "customized voice package").
//
// These are VSS web's own endpoints (/vss/deviceFilePkg/*), not in the API
// PDF. Their shapes come from VSS web 2.8's code on our server; they take the
// API token in the body like every other call (checked 2026-12-15).

// CustomVoiceFileName is the file name the camera looks for.
const CustomVoiceFileName = "CustomVoice.tar"

// DevicePackage is one package stored on VSS.
type DevicePackage struct {
	ID        string
	Name      string
	FileName  string
	CreatedBy string
	CreatedAt string
}

// PackageTask is one delivery of a package to a set of cameras.
type PackageTask struct {
	ID        string
	Name      string
	PackageID string
	// State as VSS keeps it: 1 sending, 0 paused.
	State     int
	Retries   int
	ExpiresAt string
	CreatedAt string
}

// AddDevicePackage stores a package. VSS answers with no id: find it with
// DevicePackages by name.
func (c *Client) AddDevicePackage(ctx context.Context, name, fileName string, file []byte) error {
	_, err := c.authed(ctx, func(tok string) (json.RawMessage, error) {
		var buf bytes.Buffer
		mw := multipart.NewWriter(&buf)
		// fileType 1 is the only type VSS web sends.
		for k, v := range map[string]string{"token": tok, "pkgName": name, "fileType": "1"} {
			if err := mw.WriteField(k, v); err != nil {
				return nil, err
			}
		}
		fw, err := mw.CreateFormFile("pkgFile", fileName)
		if err != nil {
			return nil, err
		}
		if _, err := io.Copy(fw, bytes.NewReader(file)); err != nil {
			return nil, err
		}
		if err := mw.Close(); err != nil {
			return nil, err
		}
		return c.postBody(ctx, "/vss/deviceFilePkg/addPkg.action", buf.Bytes(), mw.FormDataContentType())
	})
	return err
}

// DevicePackages lists the stored packages whose name contains keyword
// (empty = all).
func (c *Client) DevicePackages(ctx context.Context, keyword string) ([]DevicePackage, error) {
	raw, err := c.post(ctx, "/vss/deviceFilePkg/searchPkg.action", map[string]any{"pageNum": 1, "pageCount": 1000, "keyword": keyword})
	if err != nil {
		return nil, err
	}
	rows, err := dataList(raw, "device packages")
	if err != nil {
		return nil, err
	}
	out := make([]DevicePackage, 0, len(rows))
	for _, m := range rows {
		out = append(out, DevicePackage{ID: str(m["id"]), Name: str(m["pkgName"]), FileName: str(m["fileName"]),
			CreatedBy: str(m["createUsername"]), CreatedAt: str(m["createTime"])})
	}
	return out, nil
}

// DeleteDevicePackage removes a stored package.
func (c *Client) DeleteDevicePackage(ctx context.Context, id string) error {
	_, err := c.post(ctx, "/vss/deviceFilePkg/deletePkg.action", map[string]any{"id": idValue(id)})
	return err
}

// AddPackageTask sends a stored package to cameras. VSS answers with no id:
// find the task with PackageTasks by name. retries is VSS's tryMax, the
// failed attempts per camera before it gives up.
func (c *Client) AddPackageTask(ctx context.Context, packageID, name string, expires time.Time, retries int, deviceIDs []string) error {
	_, err := c.post(ctx, "/vss/deviceFilePkg/addTask.action", map[string]any{
		"fileId": idValue(packageID), "taskName": name, "tryMax": retries, "deviceIdList": deviceIDs,
		"expireDateTime": expires.In(deviceZone).Format("2006-01-02 15:04:05"),
	})
	return err
}

// PackageTasks lists the deliveries whose name contains keyword (empty = all).
func (c *Client) PackageTasks(ctx context.Context, keyword string) ([]PackageTask, error) {
	raw, err := c.post(ctx, "/vss/deviceFilePkg/searchTask.action", map[string]any{"pageNum": 1, "pageCount": 1000, "keyword": keyword})
	if err != nil {
		return nil, err
	}
	rows, err := dataList(raw, "package tasks")
	if err != nil {
		return nil, err
	}
	out := make([]PackageTask, 0, len(rows))
	for _, m := range rows {
		state, _ := toFloat(str(m["taskState"]))
		retries, _ := toFloat(str(m["tryMax"]))
		out = append(out, PackageTask{ID: str(m["id"]), Name: str(m["taskName"]), PackageID: str(m["fileId"]),
			State: int(state), Retries: int(retries), ExpiresAt: str(m["expireDateTime"]), CreatedAt: str(m["createTime"])})
	}
	return out, nil
}

// PackageTaskDevices is each camera's progress in one delivery, as VSS
// reports it. The fields are VSS's own and not documented, so they are
// passed through.
func (c *Client) PackageTaskDevices(ctx context.Context, taskID string) (json.RawMessage, error) {
	raw, err := c.post(ctx, "/vss/deviceFilePkg/getTaskStateList.action", map[string]any{"id": idValue(taskID)})
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 || string(raw) == "null" {
		return json.RawMessage("[]"), nil
	}
	return raw, nil
}

// DeletePackageTask stops and removes a delivery. Cameras that already have
// the package keep it.
func (c *Client) DeletePackageTask(ctx context.Context, taskID string) error {
	_, err := c.post(ctx, "/vss/deviceFilePkg/deleteTask.action", map[string]any{"id": idValue(taskID)})
	return err
}

// dataList reads VSS's paged {"dataList": [...]} answer.
func dataList(raw json.RawMessage, what string) ([]map[string]any, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	var page struct {
		DataList []map[string]any `json:"dataList"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&page); err != nil {
		return nil, fmt.Errorf("vss %s: decode: %w", what, err)
	}
	return page.DataList, nil
}

// idValue sends an id back the way VSS handed it out: a number when it is
// all digits, a string otherwise.
func idValue(id string) any {
	if id != "" && strings.Trim(id, "0123456789") == "" {
		return json.Number(id)
	}
	return id
}

// str prints an id or text VSS may send as a number or a string.
func str(v any) string {
	switch t := v.(type) {
	case nil:
		return ""
	case string:
		return strings.TrimSpace(t)
	case json.Number:
		return t.String()
	case float64:
		return strconv.FormatFloat(t, 'f', -1, 64)
	default:
		return fmt.Sprint(t)
	}
}

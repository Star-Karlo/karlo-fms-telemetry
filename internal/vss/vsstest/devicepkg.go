package vsstest

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
)

// Package is one device file package stored on the fake.
type Package struct {
	ID       int
	Name     string
	FileName string
	Body     []byte
}

// Task is one package delivery on the fake.
type Task struct {
	ID        int
	Name      string
	PackageID int
	Expires   string
	Retries   int
	Devices   []string
}

type pkgState struct {
	mu       sync.Mutex
	next     int
	packages []Package
	tasks    []Task
}

// Packages lists the stored device file packages.
func (f *Fake) Packages() []Package {
	f.pkg.mu.Lock()
	defer f.pkg.mu.Unlock()
	return append([]Package(nil), f.pkg.packages...)
}

// Tasks lists the package deliveries.
func (f *Fake) Tasks() []Task {
	f.pkg.mu.Lock()
	defer f.pkg.mu.Unlock()
	return append([]Task(nil), f.pkg.tasks...)
}

// devicePkgRoutes serves VSS web's /vss/deviceFilePkg/* as VSS web 2.8 calls
// them: ids are numbers, addPkg and addTask answer with no id.
func (f *Fake) devicePkgRoutes(mux *http.ServeMux) {
	s := &f.pkg
	mux.HandleFunc("/vss/deviceFilePkg/addPkg.action", func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseMultipartForm(32 << 20); err != nil || r.FormValue("token") == "" || r.FormValue("fileType") != "1" {
			env(w, 10003, "bad upload", nil)
			return
		}
		file, hdr, err := r.FormFile("pkgFile")
		if err != nil {
			env(w, 10003, "no pkgFile", nil)
			return
		}
		defer file.Close()
		body, _ := io.ReadAll(file)
		s.mu.Lock()
		s.next++
		s.packages = append(s.packages, Package{ID: s.next, Name: r.FormValue("pkgName"), FileName: hdr.Filename, Body: body})
		s.mu.Unlock()
		env(w, 10000, "Success", nil)
	})
	mux.HandleFunc("/vss/deviceFilePkg/searchPkg.action", func(w http.ResponseWriter, r *http.Request) {
		var body struct{ Keyword string }
		_ = json.NewDecoder(r.Body).Decode(&body)
		s.mu.Lock()
		list := []map[string]any{}
		for _, p := range s.packages {
			if strings.Contains(p.Name, body.Keyword) {
				list = append(list, map[string]any{"id": p.ID, "pkgName": p.Name, "fileName": p.FileName,
					"createUsername": "karlo-api", "createTime": "2026-12-15 10:00:00", "pkgType": 1})
			}
		}
		s.mu.Unlock()
		env(w, 10000, "Success", map[string]any{"totalCount": len(list), "pageNum": 1, "dataList": list})
	})
	mux.HandleFunc("/vss/deviceFilePkg/deletePkg.action", func(w http.ResponseWriter, r *http.Request) {
		var body struct{ ID json.Number }
		_ = json.NewDecoder(r.Body).Decode(&body)
		s.mu.Lock()
		for i, p := range s.packages {
			if body.ID.String() == itoa(p.ID) {
				s.packages = append(s.packages[:i], s.packages[i+1:]...)
				break
			}
		}
		s.mu.Unlock()
		env(w, 10000, "Success", nil)
	})
	mux.HandleFunc("/vss/deviceFilePkg/addTask.action", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			FileID   json.Number `json:"fileId"`
			TaskName string      `json:"taskName"`
			Expire   string      `json:"expireDateTime"`
			TryMax   int         `json:"tryMax"`
			Devices  []string    `json:"deviceIdList"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.TaskName == "" || len(body.Devices) == 0 {
			env(w, 10003, "bad task", nil)
			return
		}
		s.mu.Lock()
		var pkg *Package
		for i := range s.packages {
			if itoa(s.packages[i].ID) == body.FileID.String() {
				pkg = &s.packages[i]
			}
		}
		if pkg == nil {
			s.mu.Unlock()
			env(w, 10003, "no such package", nil)
			return
		}
		s.next++
		s.tasks = append(s.tasks, Task{ID: s.next, Name: body.TaskName, PackageID: pkg.ID, Expires: body.Expire,
			Retries: body.TryMax, Devices: body.Devices})
		s.mu.Unlock()
		for _, d := range body.Devices {
			f.record(Command{Device: d, Kind: "device_package", Detail: pkg.Name})
		}
		env(w, 10000, "Success", nil)
	})
	mux.HandleFunc("/vss/deviceFilePkg/searchTask.action", func(w http.ResponseWriter, r *http.Request) {
		var body struct{ Keyword string }
		_ = json.NewDecoder(r.Body).Decode(&body)
		s.mu.Lock()
		list := []map[string]any{}
		for _, t := range s.tasks {
			if strings.Contains(t.Name, body.Keyword) {
				list = append(list, map[string]any{"id": t.ID, "taskName": t.Name, "fileId": t.PackageID, "taskState": 1,
					"tryMax": t.Retries, "expireDateTime": t.Expires, "createTime": "2026-12-15 10:00:00"})
			}
		}
		s.mu.Unlock()
		env(w, 10000, "Success", map[string]any{"totalCount": len(list), "pageNum": 1, "dataList": list})
	})
	mux.HandleFunc("/vss/deviceFilePkg/getTaskStateList.action", func(w http.ResponseWriter, r *http.Request) {
		var body struct{ ID json.Number }
		_ = json.NewDecoder(r.Body).Decode(&body)
		s.mu.Lock()
		list := []map[string]any{}
		for _, t := range s.tasks {
			if itoa(t.ID) == body.ID.String() {
				for _, d := range t.Devices {
					list = append(list, map[string]any{"deviceNo": d, "taskId": t.ID, "sessionId": "s-" + d, "state": 0})
				}
			}
		}
		s.mu.Unlock()
		env(w, 10000, "Success", list)
	})
	mux.HandleFunc("/vss/deviceFilePkg/deleteTask.action", func(w http.ResponseWriter, r *http.Request) {
		var body struct{ ID json.Number }
		_ = json.NewDecoder(r.Body).Decode(&body)
		s.mu.Lock()
		for i, t := range s.tasks {
			if itoa(t.ID) == body.ID.String() {
				s.tasks = append(s.tasks[:i], s.tasks[i+1:]...)
				break
			}
		}
		s.mu.Unlock()
		env(w, 10000, "Success", nil)
	})
}

func itoa(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}

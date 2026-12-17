package tracker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	imeiA = "350000000000001"
	imeiB = "350000000000002"
	gwKey = "0123456789abcdef0123456789abcdef"
)

type api struct {
	t    *testing.T
	url  string
	q    *Queue
	pool *pgxpool.Pool
}

// newAPI serves the endpoints on a database with migration 0029. Skips without
// TEST_DATABASE_URL.
func newAPI(t *testing.T) *api {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set TEST_DATABASE_URL to run")
	}
	pool, err := pgxpool.New(context.Background(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	a := &api{t: t, q: NewQueue(pool), pool: pool}
	clean := func() {
		a.exec(`DELETE FROM tracker_setting_targets USING tracker_setting_jobs j WHERE j.id = job_id AND j.actor LIKE 'test:%'`)
		a.exec(`DELETE FROM tracker_setting_jobs WHERE actor LIKE 'test:%'`)
	}
	clean()
	t.Cleanup(clean)
	r := chi.NewRouter()
	NewHandler(a.q, func(r *http.Request) (string, bool) { return "test", r.Header.Get("X-Ingest-Key") == "fms" }, gwKey).Routes(r)
	srv := httptest.NewServer(r)
	t.Cleanup(srv.Close)
	a.url = srv.URL
	return a
}

func (a *api) exec(sql string, args ...any) {
	a.t.Helper()
	if _, err := a.pool.Exec(context.Background(), sql, args...); err != nil {
		a.t.Fatal(err)
	}
}

// call sends body as JSON and decodes the answer into out.
func (a *api) call(method, path string, body, out any) int {
	a.t.Helper()
	b, _ := json.Marshal(body)
	req, _ := http.NewRequest(method, a.url+path, bytes.NewReader(b))
	if strings.HasPrefix(path, "/v1/tracker-gateway/") {
		req.Header.Set("X-Gateway-Key", gwKey)
	} else {
		req.Header.Set("X-Ingest-Key", "fms")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		a.t.Fatal(err)
	}
	defer resp.Body.Close()
	if out != nil {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			a.t.Fatalf("%s %s: %v", method, path, err)
		}
	}
	return resp.StatusCode
}

func (a *api) job(kind string, settings map[string]any, imeis ...string) string {
	a.t.Helper()
	req := JobRequest{Kind: kind, Actor: "test:u1", Settings: settings}
	for _, i := range imeis {
		req.Trackers = append(req.Trackers, TrackerRef{IMEI: i, Model: "FMB920"})
	}
	var got JobAccepted
	if code := a.call("POST", "/v1/trackers/settings-jobs", req, &got); code != http.StatusAccepted {
		a.t.Fatalf("create job: %d", code)
	}
	return got.JobID
}

func (a *api) target(job, imei string) Target {
	a.t.Helper()
	var j Job
	a.call("GET", "/v1/trackers/settings-jobs/"+job, nil, &j)
	for _, t := range j.Targets {
		if t.IMEI == imei {
			return t
		}
	}
	a.t.Fatalf("job %s has no target %s", job, imei)
	return Target{}
}

func (a *api) claim(imeis ...string) []Command {
	a.t.Helper()
	var got ClaimResponse
	if code := a.call("POST", "/v1/tracker-gateway/claim", IMEIList{imeis}, &got); code != http.StatusOK {
		a.t.Fatalf("claim: %d", code)
	}
	return got.Commands
}

// fakeTracker answers commands the way the real ones did on 17 Dec 2026.
type fakeTracker map[string]string

func (f fakeTracker) answer(command string) string {
	verb, rest, _ := strings.Cut(command, " ")
	parts := strings.Split(rest, ";")
	if verb == "setparam" {
		for _, p := range parts {
			id, v, _ := strings.Cut(p, ":")
			f[id] = v
		}
		return "New value " + rest + ";"
	}
	for i, id := range parts {
		sep := ":"
		if i == 0 {
			sep = " Value:"
		}
		parts[i] = id + sep + f[id]
	}
	return "Param ID:" + strings.Join(parts, ";")
}

func newFake() fakeTracker {
	return fakeTracker{"10000": "180", "10100": "180", "10200": "180", "10050": "90", "10150": "90", "10250": "90"}
}

// play runs a command and everything that follows from it.
func (a *api) play(c Command, f fakeTracker) (sent []string) {
	a.t.Helper()
	for next := &c; next != nil; {
		sent = append(sent, next.Command)
		var got ResultResponse
		if code := a.call("POST", "/v1/tracker-gateway/results",
			CommandResult{ID: next.ID, Result: "replied", Reply: f.answer(next.Command)}, &got); code != http.StatusOK {
			a.t.Fatalf("result: %d", code)
		}
		next = got.Next
	}
	return sent
}

func TestWriteEndToEnd(t *testing.T) {
	a := newAPI(t)
	f := newFake()
	job := a.job(KindWrite, map[string]any{"report.moving_interval_s": 60}, imeiA, imeiB)

	var w IMEIList
	a.call("GET", "/v1/tracker-gateway/waiting", nil, &w)
	if fmt.Sprint(w.IMEIs) != fmt.Sprint([]string{imeiA, imeiB}) {
		t.Fatalf("waiting: %v", w.IMEIs)
	}
	got := a.claim(imeiA) // only A is connected
	if len(got) != 1 || got[0].IMEI != imeiA {
		t.Fatalf("claimed %+v", got)
	}
	sent := a.play(got[0], f)
	if want := []string{"getparam 10050;10150;10250", "setparam 10050:60;10150:60;10250:60", "getparam 10050;10150;10250"}; fmt.Sprint(sent) != fmt.Sprint(want) {
		t.Fatalf("sent %q", sent)
	}
	tgt := a.target(job, imeiA)
	if tgt.Status != statusDone || tgt.Actor != "test:u1" || len(tgt.Before) != 1 || tgt.Before[0].Value != 90.0 || tgt.After[0].Value != 60.0 {
		t.Fatalf("A: %+v", tgt)
	}
	if b := a.target(job, imeiB); b.Status != statusPending || b.Attempts != 0 {
		t.Fatalf("B is not connected: %+v", b)
	}

	var s SettingsResponse
	a.call("GET", "/v1/trackers/"+imeiA+"/settings", nil, &s)
	if s.Model != "FMX920" || len(s.Settings) != 1 || s.Settings[0].Value != 60.0 || s.Settings[0].ReadAt == "" {
		t.Fatalf("settings: %+v", s)
	}
	// A read fills in the rest.
	a.job(KindRead, nil, imeiA)
	a.play(a.claim(imeiA)[0], f)
	a.call("GET", "/v1/trackers/"+imeiA+"/settings", nil, &s)
	if len(s.Settings) != 2 || s.Settings[0].Value != 180.0 || s.Settings[1].Value != 60.0 {
		t.Fatalf("settings after a read: %+v", s)
	}
	var h []Target
	a.call("GET", "/v1/trackers/"+imeiA+"/settings-history", nil, &h)
	if len(h) != 2 || h[0].Kind != KindRead || h[1].Requested["report.moving_interval_s"] != 60.0 {
		t.Fatalf("history: %+v", h)
	}
}

// Two requests for one tracker run in order, never at the same time.
func TestOneAtATimeOldestFirst(t *testing.T) {
	a := newAPI(t)
	f := newFake()
	first := a.job(KindWrite, map[string]any{"report.moving_interval_s": 60}, imeiA)
	second := a.job(KindWrite, map[string]any{"report.moving_interval_s": 120}, imeiA)
	c := a.claim(imeiA)
	if len(c) != 1 {
		t.Fatalf("claimed %d", len(c))
	}
	if more := a.claim(imeiA); len(more) != 0 {
		t.Fatalf("a second command while one is open: %+v", more)
	}
	a.play(c[0], f)
	a.play(a.claim(imeiA)[0], f)
	if a.target(first, imeiA).Status != statusDone || a.target(second, imeiA).Status != statusDone || f["10050"] != "120" {
		t.Fatalf("the newest request has the last word; tracker holds %s", f["10050"])
	}
}

// Many callers at once (several ingest tasks) never hand out a command twice.
func TestClaimIsExclusive(t *testing.T) {
	a := newAPI(t)
	for i := 0; i < 5; i++ {
		a.job(KindRead, nil, imeiA, imeiB)
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	got := 0
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := a.q.claim(context.Background(), []string{imeiA, imeiB})
			if err != nil {
				t.Error(err)
			}
			mu.Lock()
			got += len(c)
			mu.Unlock()
		}()
	}
	wg.Wait()
	if got != 2 {
		t.Fatalf("handed out %d commands for 2 trackers", got)
	}
}

func TestLostReportAndExpiry(t *testing.T) {
	a := newAPI(t)
	f := newFake()
	job := a.job(KindWrite, map[string]any{"report.parked_interval_s": 60}, imeiA)
	c := a.claim(imeiA)[0]
	var r ResultResponse
	a.call("POST", "/v1/tracker-gateway/results", CommandResult{ID: c.ID, Result: "replied", Reply: f.answer(c.Command)}, &r)
	if r.Next == nil || !strings.HasPrefix(r.Next.Command, "setparam") {
		t.Fatalf("next: %+v", r.Next)
	}
	// The GPS server sends the write and restarts before reporting.
	f.answer(r.Next.Command)
	a.exec(`UPDATE tracker_setting_targets SET updated_at = now() - interval '4 minutes' WHERE job_id = $1`, job)
	if err := a.q.housekeep(context.Background()); err != nil {
		t.Fatal(err)
	}
	if code := a.call("POST", "/v1/tracker-gateway/results", CommandResult{ID: r.Next.ID, Result: "replied"}, nil); code != http.StatusGone {
		t.Fatalf("late report: %d", code)
	}
	if sent := a.play(a.claim(imeiA)[0], f); len(sent) != 1 || !strings.HasPrefix(sent[0], "getparam") {
		t.Fatalf("a write that may have arrived is read back first: %q", sent)
	}
	if s := a.target(job, imeiA); s.Status != statusDone || s.Before[0].Value != 180.0 {
		t.Fatalf("%+v", s)
	}

	job = a.job(KindRead, nil, imeiB)
	a.exec(`UPDATE tracker_setting_jobs SET expires_at = now() WHERE id = $1`, job)
	if got := a.claim(imeiB); len(got) != 0 {
		t.Fatalf("an expired request was handed out: %+v", got)
	}
	if err := a.q.housekeep(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s := a.target(job, imeiB); s.Status != statusExpired || s.Error == nil || !strings.Contains(*s.Error, "did not connect") {
		t.Fatalf("%+v", s)
	}
}

// An answer Postgres cannot store as text must not jam the queue.
func TestGarbledAnswer(t *testing.T) {
	a := newAPI(t)
	job := a.job(KindRead, nil, imeiA)
	if code := a.call("POST", "/v1/tracker-gateway/results",
		CommandResult{ID: a.claim(imeiA)[0].ID, Result: "replied", Reply: "\x00\xff garbled"}, nil); code != http.StatusOK {
		t.Fatalf("result: %d", code)
	}
	if s := a.target(job, imeiA); s.Status != statusFailed {
		t.Fatalf("%+v", s)
	}
}

func TestRefusals(t *testing.T) {
	a := newAPI(t)
	ok := TrackerRef{IMEI: imeiA, Model: "FMB920"}
	set := map[string]any{"report.moving_interval_s": 60}
	for name, req := range map[string]JobRequest{
		"no actor":       {Kind: KindWrite, Trackers: []TrackerRef{ok}, Settings: set},
		"no trackers":    {Kind: KindWrite, Actor: "test:u", Settings: set},
		"no settings":    {Kind: KindWrite, Actor: "test:u", Trackers: []TrackerRef{ok}},
		"bad kind":       {Kind: "raw", Actor: "test:u", Trackers: []TrackerRef{ok}},
		"bad imei":       {Kind: KindRead, Actor: "test:u", Trackers: []TrackerRef{{IMEI: "123", Model: "FMB920"}}},
		"listed twice":   {Kind: KindRead, Actor: "test:u", Trackers: []TrackerRef{ok, ok}},
		"unknown model":  {Kind: KindRead, Actor: "test:u", Trackers: []TrackerRef{{IMEI: imeiA, Model: "X1"}}},
		"out of range":   {Kind: KindWrite, Actor: "test:u", Trackers: []TrackerRef{ok}, Settings: map[string]any{"report.moving_interval_s": 0}},
		"too long a ttl": {Kind: KindRead, Actor: "test:u", Trackers: []TrackerRef{ok}, ExpiresInMinutes: 99999},
	} {
		if code := a.call("POST", "/v1/trackers/settings-jobs", req, nil); code != http.StatusBadRequest {
			t.Errorf("%s: %d", name, code)
		}
	}
	// Each side's key opens only its own endpoints.
	for path, header := range map[string]string{"/v1/tracker-gateway/waiting": "X-Ingest-Key", "/v1/trackers/settings-catalog": "X-Gateway-Key"} {
		req, _ := http.NewRequest("GET", a.url+path, nil)
		req.Header.Set(header, map[string]string{"X-Ingest-Key": "fms", "X-Gateway-Key": gwKey}[header])
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Errorf("%s with the other side's key: %d", path, resp.StatusCode)
		}
	}
}

package dashcam

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/karlo/fms/internal/vss"
)

func obdDevice(id, dtu, rpm string) vss.Device {
	return vss.Device{DeviceNo: id, LastStatusJSON: `{"dtu":"` + dtu + `","obd":[{"rpm":"` + rpm + `","speed":"4900","engine":"1","coolantsTemp":"83"}],"voltage":{"vcc":"28.80"}}`}
}

// End to end against a DB with migration 0027: the poller's repeated sightings
// of one report land once, a camera without OBD lands nothing, and the endpoint
// serves newest first. Skips without TEST_DATABASE_URL.
func TestOBDStoreAndEndpoint(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set TEST_DATABASE_URL to run")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer pool.Close()
	const cam = "TEST-OBD-CAM"
	clean := func() { _, _ = pool.Exec(ctx, `DELETE FROM dashcam_obd WHERE device_id IN ($1, 'TEST-NO-OBD')`, cam) }
	clean()
	t.Cleanup(clean)

	s := NewOBDStore(pool)
	noOBD := vss.Device{DeviceNo: "TEST-NO-OBD", LastStatusJSON: `{"dtu":"2026-12-04 15:00:10"}`}
	// Three polls: the camera reported at 15:00:10, then again at 15:01:40.
	s.Store(ctx, []vss.Device{obdDevice(cam, "2026-12-04 15:00:10", "1291"), noOBD})
	s.Store(ctx, []vss.Device{obdDevice(cam, "2026-12-04 15:00:10", "1291"), noOBD})
	s.Store(ctx, []vss.Device{obdDevice(cam, "2026-12-04 15:01:40", "900"), noOBD})

	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM dashcam_obd WHERE device_id IN ($1, 'TEST-NO-OBD')`, cam).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Fatalf("%d rows; want 2 (one per distinct report, none for the camera without OBD)", n)
	}

	h := &Handler{pool: pool, auth: func(*http.Request) bool { return true }}
	r := chi.NewRouter()
	h.Routes(r)
	req := httptest.NewRequest(http.MethodGet,
		"/v1/dashcams/"+cam+"/obd?from=2026-12-04T00:00:00Z&to=2026-12-05T00:00:00Z&limit=1", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body)
	}
	var got []OBDDTO
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].ReportedAt != "2026-12-04T08:01:40Z" || got[0].RPM == nil || *got[0].RPM != 900 {
		t.Fatalf("limit=1 should be the latest snapshot (08:01:40Z, rpm 900); got %+v", got)
	}
	if got[0].Raw != nil {
		t.Error("raw must be left out unless raw=1")
	}
}

// Before the migration is applied the store must pause after one log line,
// not fail every poll — and try again once the pause is over.
func TestOBDStorePausesWithoutTable(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set TEST_DATABASE_URL to run")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, url+"&options=-csearch_path%3Dempty_schema")
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer pool.Close()
	s := NewOBDStore(pool)
	s.Store(ctx, []vss.Device{obdDevice("TEST-OBD-CAM", "2026-12-04 15:00:10", "1291")})
	if until := s.offUntil.Load(); until <= time.Now().Unix() {
		t.Fatal("store should pause after finding no dashcam_obd table")
	}
	// Pause over: the next poll tries again (and, the table still missing,
	// pauses again rather than staying off for good).
	s.offUntil.Store(time.Now().Add(-time.Second).Unix())
	s.Store(ctx, []vss.Device{obdDevice("TEST-OBD-CAM", "2026-12-04 15:00:10", "1291")})
	if until := s.offUntil.Load(); until <= time.Now().Unix() {
		t.Fatal("store should have retried and paused again")
	}
}

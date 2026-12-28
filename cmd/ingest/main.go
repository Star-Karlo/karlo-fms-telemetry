// Command ingest is the multi-vendor telemetry ingestion service.
//
//	@title			Karlo FMS Ingest Service
//	@version		0.1
//	@description	Multi-vendor device telemetry intake. Devices POST readings; each is reverse-geocoded (kecamatan/kota/provinsi) and stored to the telemetry hypertable keyed by IMEI.
//	@BasePath		/
//
//	@securityDefinitions.apikey	IngestKey
//	@in							header
//	@name						X-Ingest-Key
//	@description				Named key (minted with scripts/ingest-key.sh). Devices use it to POST; every read below requires it too. Changing settings on a camera or tracker needs the shared service key or a named key that may change settings (CONTROL_KEY_NAMES).
//
//	@securityDefinitions.apikey	ServiceToken
//	@in							header
//	@name						Authorization
//	@description				Platform service token as "Bearer <token>" — for peer services (fms-api, TMS business-service) reading telemetry.
//
//	@securityDefinitions.apikey	GatewayKey
//	@in							header
//	@name						X-Gateway-Key
//	@description				The GPS server's own key, for the tracker gateway endpoints only (TRACKER_GATEWAY_KEY).
package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	httpSwagger "github.com/swaggo/http-swagger/v2"

	_ "github.com/karlo/fms/cmd/ingest/docs"
	"github.com/karlo/fms/internal/commandlog"
	"github.com/karlo/fms/internal/dashcam"
	"github.com/karlo/fms/internal/geocode"
	"github.com/karlo/fms/internal/gmt"
	"github.com/karlo/fms/internal/ingest"
	"github.com/karlo/fms/internal/tracker"
	"github.com/karlo/fms/internal/vss"
)

func main() {
	ctx := context.Background()

	dbURL := env("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/fms")
	redisAddr := env("REDIS_ADDR", "localhost:6379")
	addr := env("INGEST_ADDR", ":8082")
	precision := uint(envInt("GEOHASH_PRECISION", 7))
	ttl := time.Duration(envInt("CACHE_TTL_HOURS", 720)) * time.Hour

	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		log.Fatalf("db connect: %v", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		log.Fatalf("db ping: %v", err)
	}

	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatalf("redis ping: %v", err)
	}

	// Cold reader (Athena over S3 Parquet) for history older than the retention
	// window. Enabled only when ATHENA_OUTPUT is set; otherwise history is hot-only.
	retentionDays := envInt("RETENTION_DAYS", 14)
	var cold *ingest.ColdReader
	if out := env("ATHENA_OUTPUT", ""); out != "" {
		cold, err = ingest.NewColdReader(ctx, env("ATHENA_DATABASE", "fms"), env("ATHENA_TABLE", "telemetry_cold"), out)
		if err != nil {
			log.Fatalf("athena init: %v", err)
		}
		log.Printf("cold reader enabled: %s.%s (boundary %dd)", env("ATHENA_DATABASE", "fms"), env("ATHENA_TABLE", "telemetry_cold"), retentionDays)
	}

	// Reverse-geocode in-process (shares the geocode PostGIS lookup + Redis cache).
	geoSvc := geocode.NewService(geocode.NewStore(pool), geocode.NewCache(rdb), precision, ttl)
	// Auth accepts the legacy shared secret and/or revocable keys from the
	// ingest_key table. Keys are enabled unless explicitly turned off, so a new
	// key issued with cmd/ingestkey works without redeploying.
	apiKey := env("INGEST_API_KEY", "")
	var keys *ingest.KeyStore
	if env("INGEST_KEYS_ENABLED", "1") != "0" {
		keys = ingest.NewKeyStore(pool)
	}
	switch {
	case apiKey == "" && keys == nil:
		log.Printf("WARNING: no INGEST_API_KEY and ingest_key table disabled — /v1/ingest is OPEN (no auth)")
	case apiKey == "":
		log.Printf("ingest auth enabled (X-Ingest-Key: ingest_key table only)")
	default:
		log.Printf("ingest auth enabled (X-Ingest-Key: shared secret + ingest_key table)")
	}
	// Mobile (driver-keyed) telemetry from the phone app. Its own tables and its
	// own cold table, so the IMEI identity space and the tracker analytics stay clean.
	var mobileCold *ingest.ColdReader
	if out := env("ATHENA_OUTPUT", ""); out != "" {
		mobileCold, err = ingest.NewColdReaderFor(ctx, env("ATHENA_DATABASE", "fms"),
			env("ATHENA_MOBILE_TABLE", "mobile_cold"), out, "driver")
		if err != nil {
			log.Fatalf("athena (mobile) init: %v", err)
		}
	}
	mob := ingest.NewMobileStore(pool, mobileCold, retentionDays)

	h := ingest.NewHandler(geoSvc, ingest.NewWriter(pool), ingest.NewReader(pool, cold, retentionDays), mob, ingest.NewGreenStore(pool), apiKey, keys).
		WithServiceTokens(strings.Split(env("ACCEPTED_SERVICE_TOKENS", ""), ",")).
		// The named keys that may change device settings. Any other named key
		// only reads and sends positions.
		WithControlKeys(strings.Split(env("CONTROL_KEY_NAMES", "fms,vanguard-team,kila"), ","))

	r := chi.NewRouter()
	r.Use(middleware.RequestID, middleware.RealIP, middleware.Logger, middleware.Recoverer)
	r.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	r.Get("/swagger/*", httpSwagger.WrapHandler)
	h.Routes(r)

	// Dashcam (Howen VSS) front. Empty VSS_BASE_URL leaves the endpoints
	// answering 503 and touches nothing else. Video clips land in the same
	// cold-storage bucket as the telemetry parquet, under video/.
	//
	// VSS_PUBLIC_URL and VSS_PLAYER_* are optional: unset, the browser loads
	// the player from VSS_BASE_URL with the main account's token, as before.
	vssClient := vss.New(vss.Config{
		BaseURL:        env("VSS_BASE_URL", ""),
		Username:       env("VSS_USERNAME", ""),
		Password:       env("VSS_PASSWORD", ""),
		PublicURL:      env("VSS_PUBLIC_URL", ""),
		PlayerUsername: env("VSS_PLAYER_USERNAME", ""),
		PlayerPassword: env("VSS_PLAYER_PASSWORD", ""),
	})
	videoBucket := env("VIDEO_S3_BUCKET", env("S3_BUCKET", "karlo-fms-cold-storage"))
	videoBuckets := strings.Split(env("VIDEO_S3_BUCKETS", ""), ",")
	// Commands to cameras: settings, text, voice, intercom (dashcam/control.go).
	// VSS_SETTINGS_WRITABLE lists the settings segments a write may touch
	// ("*" = any); empty = settings are read-only. VSS_CALLBACK_BASE_URL +
	// VSS_CALLBACK_SECRET form the URL VSS posts voice delivery reports to.
	control := dashcam.NewControl(vssClient, pool, dashcam.ControlConfig{
		Writable:       strings.Split(env("VSS_SETTINGS_WRITABLE", ""), ","),
		CallbackBase:   env("VSS_CALLBACK_BASE_URL", ""),
		CallbackSecret: env("VSS_CALLBACK_SECRET", ""),
	})
	dashcam.NewHandler(vssClient, h.AuthorizedRead, videoBucket, videoBuckets, pool).
		WithControl(control, h.AuthorizedControl).Routes(r)
	go control.Run(ctx)

	// Settings on the GPS trackers. The GPS server collects the commands here
	// with TRACKER_GATEWAY_KEY; without it the endpoints answer 503.
	trackers := tracker.NewQueue(pool)
	tracker.NewHandler(trackers, h.AuthorizedControl, env("TRACKER_GATEWAY_KEY", "")).Routes(r)
	go trackers.Run(ctx)

	// Every command sent to either, in one log (Kila's log viewer).
	commandlog.NewHandler(pool, h.AuthorizedRead).Routes(r)

	// Coverage/terrain spatial grid: nightly rollup of signal + ruggedness, plus
	// the read endpoint. Seeds the hot window on startup, then rolls up daily.
	cov := ingest.NewCoverage(pool)
	cov.Route(r)
	go cov.RunRollup(ctx, retentionDays)

	// Per-device daily time-in-state + distance. Same shape as coverage: roll
	// the hot window up in the background, serve the small result. Computing it
	// per request is not an option — the aggregate over raw telemetry is ~15s
	// for a single day.
	vd := ingest.NewVehicleDay(pool)
	// Behind the key, like every other read.
	//
	// It was not, and it answered anyone: GET /v1/stats/daily with no header
	// returned per-device distance, moving and idle hours for EVERY IMEI on
	// the platform, for any date range — the same leak /v1/live had until
	// 2026-09-15, missed then because this route is registered here rather
	// than inside Handler.Routes. Every legitimate caller already sends the
	// key (fms-backend's telemetry client sets it on every request), so this
	// locks out the public and nothing else.
	r.Group(func(pr chi.Router) {
		pr.Use(h.RequireKey)
		vd.Route(pr)
	})
	go vd.RunRollup(ctx, retentionDays)

	// VSS alarm feed: poll the evidence endpoint for recent events per device,
	// persisting each (with its clip + snapshot URLs) for FMS to read. Replaces
	// the push WebSocket, which the vendor server rejects at the handshake.
	// No-op when VSS is not configured.
	go dashcam.NewEvidenceRunner(vssClient, pool).Run(ctx)

	// Push feed on top of the poller, so an alarm reaches FMS in seconds. Off
	// unless VSS_ALARM_PUSH=true: Gtrack's server rejects the handshake, and on
	// a server that accepts it the push id must first be confirmed to match the
	// poller's alarmGuid (see AlarmPushRunner).
	if env("VSS_ALARM_PUSH", "") == "true" {
		go dashcam.NewAlarmPushRunner(vssClient, pool).Run(ctx)
	}

	// GMT Teletech GPS poller: pull the whole fleet's live status every 90s and
	// store each vehicle as a telemetry reading (same shape as a device POST).
	// No-op unless GMT_API_KEY is set. The key is a secret — inject via env.
	go gmt.NewPoller(
		gmt.New(gmt.Config{BaseURL: env("GMT_BASE_URL", ""), APIKey: env("GMT_API_KEY", "")}),
		geoSvc, ingest.NewWriter(pool),
	).Run(ctx)

	log.Printf("ingest service on %s  (swagger: http://localhost%s/swagger/index.html)", addr, addr)
	// Bounded server: a client that opens a connection and never finishes its
	// headers, or trickles a body, must not hold a worker forever (slowloris).
	// WriteTimeout is generous because history and report responses are big;
	// long-running work (report render, clip download) is asynchronous anyway.
	srv := &http.Server{
		Addr:              addr,
		Handler:           r,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       60 * time.Second,
		WriteTimeout:      120 * time.Second,
		IdleTimeout:       90 * time.Second,
		MaxHeaderBytes:    64 << 10,
	}
	log.Fatal(srv.ListenAndServe())
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func envInt(k string, def int) int {
	if v := os.Getenv(k); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

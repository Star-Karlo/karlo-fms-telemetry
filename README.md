# Karlo FMS

Fleet Management System for ~3,000 vehicles across two telemetry sources:

- **Teltonika** (~2,000 units) — Codec 8/8E binary over a persistent **TCP** socket.
- **Safetrucks** (~1,000 units) — pulled/pushed via **REST** from their server.

Both sources normalize into one canonical `TelemetryEvent`
([internal/model/telemetry.go](internal/model/telemetry.go)); everything
downstream is source-agnostic.

## Scale

~3,000 vehicles × 1 ping / 90s ≈ **33 msg/s**, ~2.9M rows/day. A single-node
problem — no Kinesis, no IoT Core, no Kubernetes (those are documented upgrade
paths, not day-1).

## Stack

| Layer            | Choice                                             |
|------------------|----------------------------------------------------|
| Ingest + API/WS  | Go                                                 |
| Database         | PostgreSQL 16 + TimescaleDB + PostGIS              |
| Live state / bus | Redis 7                                            |
| Frontend         | React + TypeScript + Vite, MapLibre GL             |
| Local dev        | Docker Compose                                     |

## Data model

Tracking-first (the vehicle/asset registry was removed for now — see `0007`):

- `telemetry` — Timescale hypertable, keyed by `imei`. Required core columns:
  `time` (dateGps — device fix time), `received_at` (dateCreated), `geom`
  (lat/long), `bearing`, `speed`, `ignition`; plus `kecamatan/kabupaten/provinsi`
  (reverse-geocoded at ingest) and `metadata` jsonb (altitude, satellites, full
  vendor `io`, source, raw payload).
- `kecamatan` — Indonesia district boundary polygons (reverse-geocode reference
  data). See [scripts/geocode/](scripts/geocode/).
- `geofences` — PostGIS polygons.
- `tenants` — retained for future multi-tenancy (currently unused by telemetry).

### CAN fuel level: null when it cannot be trusted

A truck's own fuel gauge is only true while the engine runs. With the engine
off it falls back to a resting value (53-56% on K-9467-BF, whatever is in the
tank). So ingest stores `"Fuel Level (CAN)": null` in `metadata` when:

| `_fuel_null` | Meaning |
|---|---|
| `engine_off` | `Engine Speed (CAN)` is under 400 rpm. From 200 rpm it still counts as running if the truck is moving faster than 5 km/h. |
| `engine_starting` | The engine has run for less than 2 minutes, or started during a silence of more than 10 minutes. |

- Only that one value changes. Position, speed and every other field are stored
  as sent, and the original level stays in the history row's `_raw`.
- **Null is not the same as absent.** Null means the truck sent a level that
  cannot be used. Absent means it sent none.
- `/v1/live` never shows the null. It keeps the last usable level, and
  `_fuel_at` says when that was read.
- Readings with no engine speed beside them, and trackers with their own fuel
  sensor (`Fuel Level`), are not judged and stay as sent.
- The tracker's `ignition` is not used: it is often on with the engine off.
- Rows stored before this rule was released are not changed.

The rule is in `internal/ingest/canfuel.go`.

### Archived history and `metadata`

History older than `RETENTION_DAYS` is read from Parquet in S3 through Athena,
which bills by bytes scanned. `metadata` is 89% of a day's file, so it is read
only when `?fields=` names it, or when `?fields=` is absent. Leave it out unless
you use it: one truck-day scans about 0.25 GB without it and 2.3 GB with it
(measured 31 December 2026).

### History indexes (`idx_tel_imei_cover`, `idx_tel_imei_history`)

`telemetry` is partitioned by UTC day, and one truck's rows are spread over
hundreds of pages of each day among every other truck's. A covering index
holds every column a history read asks for, so that read comes from the index
alone: tens of pages per truck-day instead of about 700. They are what make the
FMS bulk behaviour report fast.

- `idx_tel_imei_cover` (`imei, time DESC` plus `geom, speed, bearing,
  ignition`) covers `fields=lat,lon,speed,bearing,ignition,time`.
- `idx_tel_imei_history` adds `jalan, kecamatan, kota, provinsi`, so it also
  covers the same read with the address (the report with events). A read that
  asks for any other column still visits the table.

`db/rds/schema.sql` creates both on a new database, and every daily partition
made later inherits them. On a live database, `telmigrate coverindex` builds
`idx_tel_imei_history` (the earlier `idx_tel_imei_cover` was built the same way
and is left as it is), with DST_DSN = the owner role. In prod, run it as
the one-off `karlo-prod-fms-dbtool` task with the command override
`["coverindex"]`, after the archiver's nightly run. It builds each partition
`CONCURRENTLY` (ingest keeps writing), attaches it, and vacuums it, printing one
line per partition. It is safe to stop and run again: finished partitions are
skipped, and an interrupted build is dropped and redone. A build that was
running when the command stopped carries on inside Postgres, and the next run
waits for it first. It exits non-zero unless the index is valid on every
partition.

### Archive layout

The nightly archiver writes each GPS day to
`s3://$S3_BUCKET/$ARCHIVE_PREFIX/date=YYYY-MM-DD/part.parquet` (`ARCHIVE_PREFIX`
defaults to `telemetry`). Rows are sorted by IMEI, then time, in row groups of
20,000, compressed with zstd. Athena bills by bytes scanned and skips the groups
that cannot hold the truck asked for: one truck-day scans about 1 MB instead of
2.2 GB (measured 31 December 2026).

`archiver rewrite -from … -to … -dst …` re-lays days already in S3. It writes to
a different folder, checks that each new file holds exactly the same rows before
uploading it, and never changes the source: the bucket has no versioning. Run it
in ap-southeast-1, beside the bucket.

## Quickstart

```bash
make up        # start Timescale + Redis
make migrate   # apply db/migrations/*.sql
make psql      # open a psql shell
make run-api   # start the HTTP API on :8080
make swagger   # regenerate the OpenAPI spec into docs/
make load-geocode  # load Indonesia kecamatan boundaries (reverse-geocode data)
```

## API docs (Swagger)

The HTTP API is documented with OpenAPI, generated from
[swaggo](https://github.com/swaggo/swag) annotations on the handlers.

- Swagger UI: <http://localhost:8080/swagger/index.html>
- Spec: `docs/swagger.json` / `docs/swagger.yaml` (regenerate with `make swagger`)

Add annotations to new handlers and rerun `make swagger` to keep the spec in
sync with the code.

## Services

Each service is a separate binary under `cmd/` (own port, own Swagger),
deployable as its own container via the shared `Dockerfile`
(`--build-arg SERVICE=<name>`).

| Service   | Port | Run (dev)         | Purpose                                        |
|-----------|------|-------------------|------------------------------------------------|
| `api`     | 8080 | `make run-api`    | REST API (vehicles, drivers, trips, …)         |
| `geocode` | 8081 | `make run-geocode`| Reverse geocode lat/lon → kecamatan/kota/prov  |

`make up` starts only infra (db + redis) for local `go run`. `make up-app`
builds + runs the app services in containers too (compose profile `app`).

### geocode

Stateless reverse-geocoder: geohash-keyed **Redis** cache in front of a PostGIS
`ST_Contains` lookup against the `kecamatan` table.

```bash
curl "http://localhost:8081/reverse?lat=-6.1751&lon=106.8272"
# {"lat":-6.1751,"lon":106.8272,"found":true,"cached":false,
#  "kecamatan":"Gambir","kabupaten":"Kota Jakarta Pusat",
#  "provinsi":"Dki Jakarta","kecamatan_code":"ID3173080"}
```

Env: `DATABASE_URL`, `REDIS_ADDR`, `GEOCODE_ADDR`, `GEOHASH_PRECISION` (7),
`CACHE_TTL_HOURS` (720). Swagger at <http://localhost:8081/swagger/index.html>.

### Dashcam clips (ingest, `/v1/dashcams/...`)

The ingest service fronts the Howen VSS camera platform, copies clips to S3, and
sends commands to the cameras. Production has used Karlo's own server
(`https://vss-web.karlo.id`) since 2026-12-05; Gtrack's (`https://vss.gtrack.co.id`)
is the rollback. Which one is only these settings.

| Env | Default | Purpose |
|---|---|---|
| `VSS_BASE_URL`, `VSS_USERNAME`, `VSS_PASSWORD` | empty (endpoints answer 503) | Camera platform login this service uses for its own calls |
| `VSS_PUBLIC_URL` | `$VSS_BASE_URL` | Root the browser loads the live and playback pages from. Set it when `VSS_BASE_URL` is a private address. Must be `https`, with a valid certificate on port 443 and on 36301, where the player opens its `wss://` video stream and the intercom page its audio. |
| `VSS_PLAYER_USERNAME`, `VSS_PLAYER_PASSWORD` | empty (main login is used) | A view-only camera platform user whose token goes into the live and playback links. The browser can read that token, and the main login's token can also cut a truck's fuel and power. Set both or neither. |
| `VSS_ALARM_PUSH` | off | `true` adds the push WebSocket next to the 90-second evidence poller, so alarms arrive within seconds. Gtrack's server rejects the handshake. Before turning it on anywhere, check on one real event that the push `alarmID` equals the poller's `alarmGuid`; if they differ, every alarm is stored twice. |
| `VSS_SETTINGS_WRITABLE` | empty (settings are read-only) | Comma-separated settings segments a write may change, or `*` for any. `SERVER`, `DIALUP`, `JTBASE`, `UPGRADE`, `WIFI` and `POWER` are refused even with `*`. See "Commands to the cameras" below. |
| `VSS_CALLBACK_BASE_URL`, `VSS_CALLBACK_SECRET` | empty | This service's public root as VSS reaches it (`https://fms-tracking.karlo.id`) and a random secret. Together they form the URL VSS posts voice delivery reports to. Without them a voice delivery counts as done when VSS accepts it, unconfirmed. |
| `VIDEO_S3_BUCKET` | `$S3_BUCKET`, else `karlo-fms-cold-storage` | Default bucket for clips |
| `VIDEO_S3_BUCKETS` | empty | Comma-separated extra buckets a download may name (a customer's own bucket, e.g. `sibasuryastorage`). Any other bucket gets 400. |

Production's VSS settings are switched with `scripts/switch-vss.sh karlo` (Karlo's own VSS at `vss-web.karlo.id`, user `karlo-api`, password in SSM `/karlo-fms/vss-karlo-password`; set `VSS_KARLO_PLAYER_USERNAME` to also use a view-only player user, password in `/karlo-fms/vss-karlo-player-password`) or `scripts/switch-vss.sh gtrack` (the rollback). It logs in to the target first, then copies the running task definition with only the VSS settings changed, so the deployed image is kept. Terraform cannot make this change, because the task definition ignores `container_definitions`. `DRY_RUN=1` shows the before and after and changes nothing.

A download with `alarm_id` copies exactly that event's uploaded clip for the
channel, found in `dashcam_alarms` (or one camera-platform search if the stored
link fails). It never pulls from the SD card.

**Vehicle data (OBD) from the cameras.** Each camera's latest status report in
the VSS device list carries the truck's OBD values. The evidence poller already
fetches that list every 90 s, and it stores each new snapshot in `dashcam_obd`:
engine on, RPM, speed, coolant temperature, fuel rate, supply voltage, odometer
and position, plus the full report as `raw`. Read it with
`GET /v1/dashcams/{deviceId}/obd?from=&to=&limit=` (newest first, so `limit=1`
gives the latest). Fields the truck's ECU does not send read 0. `fuel_rate`,
`instant_fuel` and `mileage_total` are in the device's units, not yet confirmed.
On RDS the table is created with `telmigrate dashcamobd`. Until that has run,
the service logs one line and retries every 10 minutes, so no restart is needed.

**Commands to the cameras** (`internal/dashcam/control.go`). These endpoints
accept only the shared service key (`X-Ingest-Key`, the one fms-backend sends),
a platform service token, or a named key that may change settings (see "Named
keys" below). Any other key, such as a tracker's, is refused. Every call names
an `actor` (who asked, e.g. `fms:user:42`). FMS or Kila decides who may control
which camera before it calls; this service records the actor.

| Endpoint | What it does |
|---|---|
| `GET /v1/dashcams/settings-catalog?model=` | The settings Karlo offers for a camera model, by Karlo key (no model: the models with a catalog) |
| `GET /v1/dashcams/{id}/settings-catalog` | The same, for the camera's model |
| `GET /v1/dashcams/{id}/settings/values?actor=&keys=` | Reads the catalog's settings from the camera, live, by Karlo key |
| `PUT /v1/dashcams/{id}/settings/values` | Writes settings by Karlo key, checked against the catalog |
| `GET /v1/dashcams/{id}/settings?segments=A,B&actor=` | Reads whole raw settings segments from the camera, live |
| `PUT /v1/dashcams/{id}/settings` | Writes raw fields, returns the values before and after (Karlo debugging) |
| `POST /v1/dashcams/{id}/text` | Shows a text on the camera's screen, or reads it aloud (`speak: true`) |
| `GET /v1/dashcams/{id}/intercom?actor=` | Two-way voice page (`dialog.html` on port 443, so a page can show it in a frame; its audio uses 36301) |
| `GET /v1/dashcams/{id}/listen?channel=&actor=` | Listen-only page (`RealListen.html`) |
| `POST /v1/dashcams/control-jobs` | One command (settings, settings by Karlo key, text, voice delivery, voice playback) to up to 1,000 cameras, queued |
| `GET /v1/dashcams/control-jobs/{jobId}` | Each camera's state in a job |
| `GET`, `POST /v1/dashcams/voice-files`, `DELETE /v1/dashcams/voice-files/{no}` | Voice packages (`.tar` of PCM files) on VSS, played when the platform says |
| `GET`, `POST /v1/dashcams/alert-voice-packages`, `DELETE /v1/dashcams/alert-voice-packages/{id}` | Alert voice packages (`CustomVoice.tar`) on VSS: the voices a camera speaks on its own alerts |
| `POST /v1/dashcams/alert-voice-packages/{id}/deliveries` | Sends an alert voice package to listed cameras through one VSS delivery task |
| `GET /v1/dashcams/alert-voice-deliveries`, `GET`, `DELETE /v1/dashcams/alert-voice-deliveries/{id}` | Deliveries, each camera's progress, stop and remove |
| `GET /v1/dashcams/{id}/commands` | The camera's command log |

- **The camera must be online.** A direct call to an offline camera answers
  `offline: true` and changes nothing. A control job waits: every 30 s the
  runner sends to each waiting camera that is online, retries a refusal up to
  3 times (offline time does not count), and marks a camera still offline when
  the job expires (default 24 h, at most 7 days) as `expired`. A camera's
  queued settings go out one job at a time, oldest first, so a retried older
  job never overwrites a newer value; texts and voices do not wait.
- **Queued settings by Karlo key:** a control job with `kind: setting_values`
  and `values` (`{"dms.phone.pre_record_s": 10}`) is checked against the catalog
  like `PUT /settings/values`, and stored as a `settings` job with the camera's
  own fields. A camera VSS does not know, or whose model has no catalog, is
  `failed` with the reason and never sent to, and the others are queued; 404
  only when no camera can be used. Cameras whose models keep the settings in
  different fields need one job per model (400).
- **The settings catalog** (`internal/dashcam/catalog.go`, one file per model,
  e.g. `catalog_mc30.go`) is how FMS, Kila and master data change settings.
  Each setting has a stable Karlo key (`dms.smoking.interval_s`) mapped to the
  camera's own segment and field (`DMS` `smoke_alarm.delay`), with labels in
  English and Indonesian, type, unit, range or options, and a level (`basic`
  for client admins, `advanced` for Karlo staff). This service only labels the
  level; master data decides who may use which. Master data stores profiles by
  key, so another model maps the same key to its own field. A key write must
  be in the camera model's catalog and `confirmed` (403 otherwise) and fit its
  range (400); it is not governed by `VSS_SETTINGS_WRITABLE`. Unconfirmed
  entries (the G-sensor thresholds and waits, whose unit the manual and the
  camera disagree on) are read but not written. A model with no catalog is
  read-only by key. Sources for MC30-01: the camera's own reads
  (`testdata/mc30-01-settings.json`, which the tests check every path
  against), VSS web's parameter pages for labels, options and ranges, and the
  Howen MC30-01H manual for meanings. Where none gives a range, the entry's
  note says the range is Karlo's.
- **Alert video length.** Every DMS and ADAS alert has
  `<alert>.pre_record_s` (field `holdtime`): seconds of video kept from before
  the alert, 0 to 30. The clips of 1-5 Dec 2026 all started 5 s before the
  alert and ran 4-5 s after it, matching the value 5 on every alert. Writes
  were proven on camera 2595003744 on 21 Dec 2026; a clip recorded with another
  value has not been seen yet, because no alarm has reached Karlo's VSS since
  5 Dec. Severe eye closure, fatigue and severe yawning
  (`dms.eyes_closed_severe`, `dms.fatigue`, `dms.yawning_severe`) are read-only
  (403 on a write) until a write is proven on a camera. The seconds after the
  alert are a camera-wide storage setting whose segment Howen has not named
  yet, so it is not offered. In SPEED and GSENSOR the same field name,
  `holdtime`, is the wait before alerting.
- **Alert voice packages** change what the camera says on its own alerts
  (phone call, smoking, ...); voice files are what the platform tells it to
  play. A package is stored on VSS as `CustomVoice.tar`, the name the MC30
  looks for (MC30 manual §6.2.8, VSS manual §2.7.4.2–3), and sent by a VSS
  "device file package" task: VSS delivers to each listed camera when it is
  online and retries until the delivery expires (default 72 h, at most 30
  days; 3 failed attempts per camera by default). Cameras are listed one by
  one, at most 500, each must be known to VSS, and each gets a command log row
  (`alert_voice_package`). What goes inside the `.tar` (which file is which
  alert, the audio format) is Howen's and not documented; telemetry checks only
  that it is a readable tar with files and lists them. Try one camera first:
  the way back from a package the camera does not understand is Howen's stock
  package. The `/vss/deviceFilePkg/*` calls are VSS web's own, not in the API
  PDF; their shapes come from VSS web 2.8's code.
- **Settings segment names** (`VERSIONINFO`, `JTBASE`, `DMS`, `ADAS`, `SPEED`,
  `GSENSOR`, `STORE`, ...) are the `postKey` values in VSS web's
  `js/parameter/MDVR_web.js`; VSS cannot list them through the API. A read of
  a segment shows its field names. `DMS` and `ADAS` hold one group per alarm
  (`smoke_alarm`, `fcw_alarm`, ...); some names carry the camera's own typos
  (`close_eys_alarm`, `AlmTrigerHoldTime`). A write may
  touch only segments in `VSS_SETTINGS_WRITABLE`. Every write reads the
  segments first, lays the requested fields over them, down into groups, and
  sends the whole segments back (the API never says a partial segment is
  safe), and the log keeps the old values. A segment the camera returns
  nothing for is not written, and a field name it did not report is refused
  (400).
  Numbers go as text, as the camera reports them. `SERVER` (center
  addresses), `DIALUP` (APN), `JTBASE` (device id, center protocols),
  `UPGRADE`, `WIFI` (4G proxy) and `POWER` (shutdown, timed power off) are
  never written through the API, even with `*`: each can cut a camera off from
  VSS, and undoing that takes a truck visit. Change them in VSS web.
- **Not offered:** restart, factory reset, fuel cut and power cut.
- **Voice:** upload a package, deliver it with a `voice_issue` job (done when VSS
  posts its delivery report to `/v1/vr/{VSS_CALLBACK_SECRET}`; VSS refuses
  the upload when that URL is too long, so keep it within 64 characters),
  then play a file from it with a `voice_play` job. Live speech to many cameras
  at once exists only in the VSS web screen.
- **Intercom and listen links** carry a VSS token, like the live links: open them
  at once, never store them. With a player user configured, that VSS user needs
  the intercom right.
- Every command sent, and every link minted, goes to `dashcam_commands`. Writes
  refuse to run without the database (503), so nothing reaches a camera
  unrecorded. On RDS the tables are created with `telmigrate dashcamcontrol`.
- Production's control settings are set with `scripts/set-vss-control.sh`
  (`WRITABLE=SEG1,SEG2` to allow settings writes, `DRY_RUN=1` to preview). It
  creates the callback secret in SSM `/karlo-fms/vss-callback-secret` the first
  time, then copies the running task definition like `switch-vss.sh`.

**Local loop without the real camera platform** (its logins are rate-limited and
shared with production):

```bash
make up                 # db + redis + LocalStack S3 (bucket karlo-fms-local-video)
make fake-vss           # fake camera platform on :8090 (FAKE-CAM-1, FAKE-CAM-2)
DATABASE_URL=postgres://postgres:postgres@localhost:5436/fms INGEST_API_KEY=local-dev-key \
VSS_BASE_URL=http://localhost:8090 VSS_USERNAME=x VSS_PASSWORD=x \
VIDEO_S3_BUCKET=karlo-fms-local-video VIDEO_S3_BUCKETS=karlo-fms-local-video \
AWS_ENDPOINT_URL_S3=http://s3.localhost.localstack.cloud:4566 \
AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_REGION=ap-southeast-1 \
make run-ingest
```

fms-backend calls the dashcam endpoints with that key (`TELEMETRY_API_KEY`).
`dashcam_alarms` fills within ~90 s. The fake's SD-card endpoint always answers
"no data" and logs `SD-CARD PULL`, so an accidental SD pull shows up.

### Settings on the GPS trackers (ingest, `/v1/trackers/...`)

`internal/tracker` reads and changes settings on the Teltonika trackers: how
often they record while parked and moving and, on the FMB150, whether they send
Fuel Consumed from the CAN bus. This service delivers the change and logs it.
Business rules are FMS's, checked before it calls: who may change which tracker
(recorded here as `actor`) and which values a customer may choose. Only the
tracker's own limits are checked here.

The trackers connect to the GPS server (GPS-NEW, in Singapore), not to this
service. The GPS server asks here every 5 seconds which trackers have a command
waiting, takes the commands of those connected to it, and posts the answers
back. It decides nothing except its own allow lists, so no port is opened on it.

| Endpoint | Key | What it does |
|---|---|---|
| `GET /v1/trackers/settings-catalog?model=` | service | The settings Karlo offers for a model (no model: the models) |
| `POST /v1/trackers/settings-jobs` | service | Reads or writes settings on 1 to 1,000 trackers, queued |
| `GET /v1/trackers/settings-jobs/{jobId}` | service | Where each tracker stands |
| `GET /v1/trackers/{imei}/settings` | service | The settings as the tracker last reported them |
| `GET /v1/trackers/{imei}/settings-history` | service | Who asked what, the values before and after, how it ended |
| `GET /v1/tracker-gateway/waiting`, `POST .../claim`, `POST .../results` | gateway | For the GPS server only |

"service" is the shared key fms-backend sends, a platform service token or a
named key that may change settings, never a tracker's own ingest key. "gateway" is `X-Gateway-Key` = `TRACKER_GATEWAY_KEY`,
at least 32 characters; without it tracker settings answer 503.

```bash
curl -X POST localhost:8082/v1/trackers/settings-jobs -H "X-Ingest-Key: $INGEST_API_KEY" -d '{
  "kind": "write", "actor": "fms:user:42",
  "trackers": [{"imei": "350000000000001", "model": "FMB920"}],
  "settings": {"report.moving_interval_s": 60}}'
```

- **A write is three commands**: read, write, read again. It is `done` only when
  the tracker itself reports the new values. A tracker that already holds them is
  not written to.
- **A tracker that is not connected** is waited for until the job expires
  (default 24 h, at most 7 days). Waiting does not count as an attempt. After 5
  unanswered commands or writes that did not take, the tracker is `failed`.
- **An unanswered write may have arrived**, so it is read back before it is sent
  again. An `expired` or `failed` row says so when that check never happened.
- **One command per tracker at a time**, oldest request first: a tracker's answer
  does not say which command it belongs to.
- **Every setting goes to all three networks** (home, roaming, unknown), because
  the SIMs roam. `value` is null when a tracker holds different values per
  network; `parameters` shows each.
- **The catalog** is `internal/tracker/catalog.go`. FMB920 and FMC920 share
  `FMX920`. FMB003 is read-only until one has been tried. Parameters 2000-2999
  (APN, server address) and 13000-13999 (FOTA WEB) can never be added: a wrong
  value cuts the tracker off and takes a visit to the truck to undo.

Turning it on in production, in this order: deploy; create the tables with the
one-off `karlo-prod-fms-dbtool` task and the command override
`["trackersettings"]` (the deploy gives that task the new image); apply
`FMS/infra` so the task may read the key; run `scripts/set-tracker-gateway.sh`;
give the GPS server the same key (its `docs/tracker-commands.md`).

To turn it off, remove `command.telemetry_url` from the GPS server's config and
restart it; requests then wait and expire.

### One log of every command (ingest, `GET /v1/command-log`)

`internal/commandlog` shows every command sent to a tracker or camera, newest
first: who asked, when, what for, the values before and after, and how it ended.
Kila's log viewer reads it to trace a wrong setting. It only reads the tables the
two sections above write, so any key that may read telemetry may call it.

| Query | What it filters |
|---|---|
| `source` | `tracker` or `dashcam` |
| `device` | IMEI or camera id, exact |
| `actor` | Part of who asked, any case |
| `action` | `read`, `write`, or `other` (text, voice, listen, intercom) |
| `status` | `pending`, `sending`, `done`, `failed`, `offline`, `expired` |
| `from`, `to` | When it was asked, RFC3339; `to` itself is not included |
| `limit`, `cursor` | Rows per page (default 100, max 500), and the previous page's `next_cursor` |

- **`changes`** lists each setting a write asked for, plus any other value that
  moved. `requested` is null for a change nobody asked for. A `done` row whose
  `after` differs from `requested` did not take.
- **Not in the log:** changes made in VSS web, Teltonika FOTA WEB or the
  Configurator, and commands sent with `scripts/commands.py` on the GPS server
  (those are only in that server's journal). A `before` that differs from the
  previous row's `after` is the sign of one.

### Named keys (`X-Ingest-Key`)

Each sender, service or team has its own key, made with
`scripts/ingest-key.sh create <name>`. The key itself goes to SSM
`/karlo-fms/ingest-key-<name>`; the database keeps only its hash. `list` shows
every key and when it was last used; `revoke <id>` switches one off within 60 s
without touching the others.

| Key | Send positions, read | Change settings, send commands |
|---|---|---|
| A name in `CONTROL_KEY_NAMES` (default `fms,vanguard-team`, any case) | yes | yes |
| Any other name (tracker vendors, Kila) | yes | no |
| The shared `INGEST_API_KEY` | yes | yes |

- The stored `actor` starts with the key that was really used, so a name cannot
  be borrowed: `budi` on the key `vanguard-team` is logged as `vanguard-team:budi`, and
  `fms:user:42` on the key `fms` stays as it is. The shared key shows as
  `shared-env:`, a platform service token as `service-token:`. Rows from before
  this rule have no such name in front.
- The name decides what a key may do. Create a key called `fms` or `vanguard-team`
  only for FMS and for Karlo's developers.

## Build phases

- [x] **Phase 0** — infra, core schema, RLS, canonical event.
- [x] **Geocode** — kecamatan master data + reverse-geocode service.
- [ ] **Phase 1** — ingest core: writer (Timescale history + Redis live state).
- [ ] **Phase 2** — Teltonika TCP gateway (Codec 8) + device simulator.
- [ ] **Phase 3** — Safetrucks REST adapter.
- [ ] **Phase 4** — REST API + WebSocket (vehicles, live positions).
- [ ] **Phase 5** — React/MapLibre live map + vehicle list.
- [ ] **Migration** — one-time ETL of 200 GB historical data.

-- 0027_dashcam_obd.sql — the truck's OBD/CAN values as the dashcam reports
-- them, one snapshot per camera per poll.
--
-- Source: VSS's device list (findAll) carries each camera's latest status
-- report, whose `obd` block holds engine on, RPM, speed, coolant temperature,
-- fuel rate and more. The evidence poller already fetches that list every 90 s;
-- it now keeps the OBD snapshot instead of discarding it. A camera that has not
-- reported since the last poll repeats the same report time, which the primary
-- key drops — rows accrue only while the truck is reporting.
--
-- Tenant-agnostic, keyed by the VSS device id like dashcam_alarms. FMS maps the
-- camera to a vehicle.
--
-- On RDS this is created by `telmigrate dashcamobd` (safe on a live DB); the
-- same table is in db/rds/schema.sql. Idempotent.

CREATE TABLE IF NOT EXISTS dashcam_obd (
  device_id     text        NOT NULL,
  -- The camera's report time (status dtu), device-local WIB, stored as an instant.
  reported_at   timestamptz NOT NULL,
  engine_on     boolean,
  rpm           double precision,
  -- km/h. The device sends 0.01 km/h (4900 beside a 49.37 km/h GPS fix).
  speed_kmh     double precision,
  coolant_c     double precision,
  -- engineFuelRate / instanFuel / mileage.total, in the device's units —
  -- not yet confirmed; raw keeps the original report.
  fuel_rate     double precision,
  instant_fuel  double precision,
  -- The truck's supply voltage at the camera (voltage.vcc), volts.
  supply_volts  double precision,
  mileage_total double precision,
  lat           double precision,
  lon           double precision,
  -- The camera's full status report (lastStatusJson), for fields not modelled.
  raw           jsonb,
  received_at   timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (device_id, reported_at)
);

DO $$ BEGIN RAISE NOTICE 'dashcam_obd ready'; END $$;

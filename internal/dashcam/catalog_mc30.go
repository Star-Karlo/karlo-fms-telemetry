package dashcam

// The Howen MC30-01 settings catalog. See catalog.go for the sources. VSS
// reports both our cameras as MC30-01, although one is an MC30-01H; the
// settings read from both have the same shape.

func init() { register(mc30Catalog()) }

func ptr(f float64) *float64 { return &f }

// alarm is one alert group inside a segment, e.g. DMS smoke_alarm.
type alarm struct {
	key, path, en, id string
}

// Ranges no source gives are Karlo's choice.
const karloRange = "range set by Karlo; neither VSS web nor the manual gives one"

// preRecordNote explains the pre-record setting and how far it is proven.
const preRecordNote = "seconds of video kept from before the alert; Howen suggests 3 to 5, every alert came with 5 (clips 1-5 Dec 2026 started 5 s before). " +
	"Writes proven on camera 2595003744 on 21 Dec 2026 (5, 8, 30 and back); a clip recorded with another value is not seen yet. " +
	"The time after the alert is a camera-wide setting not offered yet"

// preRecordUnproven is preRecordNote for the alerts whose write no camera has
// taken yet. Its text is also the 403's reason.
const preRecordUnproven = "seconds of video kept from before the alert; the camera reports 5, but no write has been tried on a camera yet"

func mc30Catalog() *Catalog {
	var es []CatalogEntry
	add := func(e CatalogEntry) { es = append(es, e) }

	// DMS: one group per driver alert. The manual's Speed / Interval /
	// TriggerHold / Pre-Recording are limit / delay / AlmTrigerHoldTime /
	// holdtime; "Buzzer" is the alert voice in the cab. Karlo's "Settingan Standar dms adas" sheet uses
	// the same three numbers.
	dms := []alarm{
		{"phone", "call_alarm", "Phone call", "Menelepon"},
		{"smoking", "smoke_alarm", "Smoking", "Merokok"},
		{"eyes_closed", "close_eys_alarm", "Eyes closed", "Mata terpejam"},
		{"yawning", "yawn_alarm", "Yawning", "Menguap"},
		{"distracted", "distract_driving_alarm", "Distracted driving", "Tidak fokus (distraksi)"},
		{"camera_cover", "lens_covered_alarm", "Camera covered", "Kamera ditutup"},
		{"seatbelt", "seatbelt_unfastened_alarm", "Seat belt not fastened", "Sabuk pengaman tidak dipakai"},
		{"no_driver", "driver_abnormal_alarm", "No driver", "Pengemudi tidak terdeteksi"},
		{"ir_blocking", "ir_blocking_alarm", "Infrared-blocking sunglasses", "Kacamata hitam penghalang inframerah"},
	}
	for _, a := range dms {
		g := "dms." + a.key
		add(onOff(g, "DMS", a, LevelBasic))
		add(CatalogEntry{Key: g + ".min_speed_kmh", Group: g, Segment: "DMS", Path: a.path + ".limit",
			LabelEN: a.en + ": minimum speed to alert", LabelID: a.id + ": kecepatan minimum untuk alert",
			Type: TypeInt, Unit: "km/h", Min: ptr(0), Max: ptr(200), Level: LevelBasic, Confirmed: true, Note: karloRange})
		add(CatalogEntry{Key: g + ".interval_s", Group: g, Segment: "DMS", Path: a.path + ".delay",
			LabelEN: a.en + ": interval between the same alert", LabelID: a.id + ": jeda antar alert yang sama",
			Type: TypeInt, Unit: "s", Min: ptr(0), Max: ptr(3600), Level: LevelBasic, Confirmed: true, Note: karloRange})
		add(CatalogEntry{Key: g + ".trigger_hold_s", Group: g, Segment: "DMS", Path: a.path + ".AlmTrigerHoldTime",
			LabelEN: a.en + ": how long before it alerts", LabelID: a.id + ": lama kejadian sebelum alert",
			Type: TypeFloat, Unit: "s", Min: ptr(0.5), Max: ptr(10), Level: LevelAdvanced, Confirmed: true})
		add(preRecord(g, "DMS", a, true, preRecordNote))
		add(voice(g, "DMS", a))
		add(recordVideo(g, "DMS", a))
	}
	// Fatigue is reported from repeated eyes-closed alerts; its limit is not
	// a speed (the manual counts alerts), so only on/off and voice are offered.
	fatigue := alarm{"fatigue", "fatigue_driving_alarm", "Fatigue", "Kelelahan"}
	add(onOff("dms.fatigue", "DMS", fatigue, LevelBasic))
	add(voice("dms.fatigue", "DMS", fatigue))
	for _, a := range []alarm{
		{"eyes_closed_severe", "close_eys_serious_alarm", "Severe eye closure", "Mata terpejam berat"},
		fatigue,
		{"yawning_severe", "yawn_serious_alarm", "Severe yawning", "Menguap berat"},
	} {
		add(preRecord("dms."+a.key, "DMS", a, false, preRecordUnproven))
	}

	// ADAS: forward camera alerts. Sensitivity 0-15 is from VSS web. ADAS's
	// AlmTrigerHoldTime is not shown in VSS web and is left out.
	adas := []alarm{
		{"fcw", "fcw_alarm", "Forward collision warning", "Peringatan tabrakan depan"},
		{"hmw", "hmw_alarm", "Headway (following distance) warning", "Peringatan jarak dengan kendaraan depan"},
		{"ldw", "ldw_alarm", "Lane departure warning", "Peringatan keluar jalur"},
		{"pcw", "pcw_alarm", "Pedestrian collision warning", "Peringatan tabrakan pejalan kaki"},
	}
	for _, a := range adas {
		g := "adas." + a.key
		add(onOff(g, "ADAS", a, LevelBasic))
		add(CatalogEntry{Key: g + ".min_speed_kmh", Group: g, Segment: "ADAS", Path: a.path + ".limit",
			LabelEN: a.en + ": minimum speed to alert", LabelID: a.id + ": kecepatan minimum untuk alert",
			Type: TypeInt, Unit: "km/h", Min: ptr(0), Max: ptr(200), Level: LevelBasic, Confirmed: true, Note: karloRange})
		add(CatalogEntry{Key: g + ".interval_s", Group: g, Segment: "ADAS", Path: a.path + ".delay",
			LabelEN: a.en + ": interval between the same alert", LabelID: a.id + ": jeda antar alert yang sama",
			Type: TypeInt, Unit: "s", Min: ptr(0), Max: ptr(3600), Level: LevelBasic, Confirmed: true, Note: karloRange})
		add(CatalogEntry{Key: g + ".sensitivity", Group: g, Segment: "ADAS", Path: a.key + "_sensitivity",
			LabelEN: a.en + ": sensitivity", LabelID: a.id + ": sensitivitas",
			Type: TypeInt, Min: ptr(0), Max: ptr(15), Level: LevelAdvanced, Confirmed: true,
			Note: "VSS web range; which end is more sensitive is not documented"})
		add(preRecord(g, "ADAS", a, true, preRecordNote))
		add(voice(g, "ADAS", a))
		add(recordVideo(g, "ADAS", a))
	}

	// SPEED: limit is km/h, except parking (seconds) and harsh
	// acceleration/braking (km/h gained or lost in one second); delay is the
	// interval, holdtime the wait before alerting ("Wait(seconds)" in VSS
	// web). Ranges are VSS web's. The manual says Buzzer is N/A here.
	speed := []struct {
		alarm
		limitKey, unit, en, id string
	}{
		{alarm{"parking", "stopalarm", "Parked too long", "Parkir terlalu lama"}, "limit_s", "s", "parked longer than", "parkir lebih dari"},
		{alarm{"low_speed_warning", "lowprealarm", "Low speed warning", "Peringatan kecepatan rendah"}, "limit_kmh", "km/h", "below", "di bawah"},
		{alarm{"low_speed_alarm", "lowalarm", "Low speed alarm", "Alarm kecepatan rendah"}, "limit_kmh", "km/h", "below", "di bawah"},
		{alarm{"overspeed_warning", "highprealarm", "Overspeed warning", "Peringatan kecepatan berlebih"}, "limit_kmh", "km/h", "above", "di atas"},
		{alarm{"overspeed_alarm", "highalarm", "Overspeed alarm", "Alarm kecepatan berlebih"}, "limit_kmh", "km/h", "above", "di atas"},
		{alarm{"overspeed_alarm2", "high_spd_alarm2", "Overspeed alarm, level 2", "Alarm kecepatan berlebih tingkat 2"}, "limit_kmh", "km/h", "above", "di atas"},
		{alarm{"harsh_acceleration", "harshacc", "Harsh acceleration", "Akselerasi mendadak"}, "limit_kmh_per_s", "km/h per s", "speed gained in 1 s above", "kenaikan kecepatan dalam 1 detik di atas"},
		{alarm{"harsh_braking", "harshbraking", "Harsh braking", "Pengereman mendadak"}, "limit_kmh_per_s", "km/h per s", "speed lost in 1 s above", "penurunan kecepatan dalam 1 detik di atas"},
		{alarm{"idle", "idle", "Idling", "Idle (mesin menyala, kendaraan diam)"}, "limit_kmh", "km/h", "speed below", "kecepatan di bawah"},
	}
	for _, s := range speed {
		g := "speed." + s.key
		add(onOff(g, "SPEED", s.alarm, LevelBasic))
		add(CatalogEntry{Key: g + "." + s.limitKey, Group: g, Segment: "SPEED", Path: s.path + ".limit",
			LabelEN: s.alarm.en + ": " + s.en, LabelID: s.alarm.id + ": " + s.id,
			Type: TypeInt, Unit: s.unit, Min: ptr(0), Max: ptr(999), Level: LevelBasic, Confirmed: true})
		add(CatalogEntry{Key: g + ".interval_s", Group: g, Segment: "SPEED", Path: s.path + ".delay",
			LabelEN: s.alarm.en + ": interval between the same alert", LabelID: s.alarm.id + ": jeda antar alert yang sama",
			Type: TypeInt, Unit: "s", Min: ptr(0), Max: ptr(9999), Level: LevelBasic, Confirmed: true})
		add(CatalogEntry{Key: g + ".wait_s", Group: g, Segment: "SPEED", Path: s.path + ".holdtime",
			LabelEN: s.alarm.en + ": wait before alerting", LabelID: s.alarm.id + ": tunggu sebelum alert",
			Type: TypeInt, Unit: "s", Min: ptr(0), Max: ptr(9999), Level: LevelAdvanced, Confirmed: true})
		add(recordVideo(g, "SPEED", s.alarm))
	}

	// GSENSOR. The manual gives limits in g (tilt in degrees) and a wait of at
	// least 0.1 s, but the camera keeps whole numbers (limit 30, 43, 61, 100)
	// and VSS web shows them raw, so the scale is unknown: limit and wait are
	// read-only until a test pins them down.
	const gScale = "unit unknown: the manual says g (tilt: degrees) but the camera keeps whole numbers like 30; confirm the scale with Howen or a test"
	const gWait = "unit unknown: VSS web says seconds, the manual says at least 0.1 s; confirm with Howen or a test"
	gsensor := []alarm{
		{"x_axis", "xalarm", "G-sensor X axis", "G-sensor sumbu X"},
		{"y_axis", "yalarm", "G-sensor Y axis", "G-sensor sumbu Y"},
		{"z_axis", "zalarm", "G-sensor Z axis", "G-sensor sumbu Z"},
		{"impact", "hitalarm", "Impact", "Benturan"},
		{"rollover", "tiltalarm", "Rollover", "Terguling"},
		{"harsh_cornering", "turnalarm", "Harsh cornering", "Menikung tajam"},
		{"harsh_acceleration", "Acceleration", "Harsh acceleration (G-sensor)", "Akselerasi mendadak (G-sensor)"},
		{"harsh_braking", "SharpSlowdown", "Harsh braking (G-sensor)", "Pengereman mendadak (G-sensor)"},
	}
	for _, a := range gsensor {
		g := "gsensor." + a.key
		add(onOff(g, "GSENSOR", a, LevelBasic))
		add(CatalogEntry{Key: g + ".limit_raw", Group: g, Segment: "GSENSOR", Path: a.path + ".limit",
			LabelEN: a.en + ": threshold", LabelID: a.id + ": ambang batas",
			Type: TypeInt, Min: ptr(0), Max: ptr(999), Level: LevelAdvanced, Note: gScale})
		add(CatalogEntry{Key: g + ".interval_s", Group: g, Segment: "GSENSOR", Path: a.path + ".delay",
			LabelEN: a.en + ": interval between the same alert", LabelID: a.id + ": jeda antar alert yang sama",
			Type: TypeInt, Unit: "s", Min: ptr(0), Max: ptr(9999), Level: LevelAdvanced, Confirmed: true})
		add(CatalogEntry{Key: g + ".wait_raw", Group: g, Segment: "GSENSOR", Path: a.path + ".holdtime",
			LabelEN: a.en + ": wait before alerting", LabelID: a.id + ": tunggu sebelum alert",
			Type: TypeInt, Min: ptr(0), Max: ptr(9999), Level: LevelAdvanced, Note: gWait})
		add(recordVideo(g, "GSENSOR", a))
	}

	// OVERTIME_DRIVING: ranges and units from VSS web and manual 6.5.12.
	// workMode is the on/off switch for the whole feature.
	ot := func(key, path, en, id, unit string, min, max float64, level string) {
		add(CatalogEntry{Key: "overtime." + key, Group: "overtime", Segment: "OVERTIME_DRIVING", Path: path,
			LabelEN: "Overtime driving: " + en, LabelID: "Mengemudi terlalu lama: " + id,
			Type: TypeInt, Unit: unit, Min: ptr(min), Max: ptr(max), Level: level, Confirmed: true})
	}
	add(CatalogEntry{Key: "overtime.mode", Group: "overtime", Segment: "OVERTIME_DRIVING", Path: "workMode",
		LabelEN: "Overtime driving: mode", LabelID: "Mengemudi terlalu lama: mode",
		Type: TypeEnum, Level: LevelBasic, Confirmed: true, Options: []CatalogOption{
			{0, "Off", "Mati"}, {1, "On, without driver attendance", "Aktif, tanpa absensi pengemudi"},
			{2, "On, with driver attendance", "Aktif, dengan absensi pengemudi"}}})
	ot("warning_after_min", "FatigueWarningTime", "warn after driving", "peringatan setelah mengemudi", "min", 30, 600, LevelBasic)
	ot("alarm_after_min", "FatigueAlarmTime", "alarm after driving", "alarm setelah mengemudi", "min", 30, 600, LevelBasic)
	ot("min_rest_min", "minRestTime", "shortest rest that counts", "istirahat terpendek yang dihitung", "min", 1, 60, LevelBasic)
	ot("rest_needed_min", "RestOkTime", "total rest needed", "total istirahat yang dibutuhkan", "min", 10, 60, LevelBasic)
	ot("parked_below_kmh", "stopSpeed", "counts as parked below", "dianggap parkir di bawah", "km/h", 3, 5, LevelAdvanced)
	ot("drive_filter_s", "driveValidTime", "driving must last before it counts", "lama mengemudi sebelum dihitung", "s", 1, 30, LevelAdvanced)
	ot("park_filter_s", "stopValidTime", "parking must last before it counts", "lama parkir sebelum dihitung", "s", 1, 30, LevelAdvanced)
	ot("warning_repeat_min", "WarningTipTime", "repeat the warning every", "ulangi peringatan setiap", "min", 1, 10, LevelAdvanced)
	ot("alarm_repeat_min", "AlarmTipTime", "repeat the alarm every", "ulangi alarm setiap", "min", 1, 10, LevelAdvanced)
	ot("report_every_min", "AlarmReportInterval", "report to the platform every", "laporkan ke platform setiap", "min", 0, 30, LevelAdvanced)
	add(voice("overtime", "OVERTIME_DRIVING", alarm{"", "overtime_alarm", "Overtime driving", "Mengemudi terlalu lama"}))

	// LANGUAGE: the voice the camera speaks alerts in. Volume was written and
	// read back on 2595003744 on 2026-12-11.
	add(CatalogEntry{Key: "voice.volume", Group: "voice", Segment: "LANGUAGE", Path: "VoiceVolume",
		LabelEN: "Alert voice volume", LabelID: "Volume suara alert",
		Type: TypeInt, Min: ptr(0), Max: ptr(5), Level: LevelBasic, Confirmed: true})
	add(CatalogEntry{Key: "voice.startup_sound", Group: "voice", Segment: "LANGUAGE", Path: "VoiceOnOff",
		LabelEN: "Voice when the camera starts", LabelID: "Suara saat kamera menyala",
		Type: TypeBool, Level: LevelAdvanced, Confirmed: true})
	add(CatalogEntry{Key: "voice.language", Group: "voice", Segment: "LANGUAGE", Path: "lang",
		LabelEN: "Voice language", LabelID: "Bahasa suara",
		Type: TypeEnum, Level: LevelAdvanced, Confirmed: true, Options: []CatalogOption{
			{0, "Chinese", "Mandarin"}, {1, "English", "Inggris"}, {2, "Russian", "Rusia"}}})

	return &Catalog{Model: "MC30-01", Aliases: []string{"MC30-01H"}, Entries: es}
}

func onOff(group, segment string, a alarm, level string) CatalogEntry {
	return CatalogEntry{Key: group + ".enabled", Group: group, Segment: segment, Path: a.path + ".enable",
		LabelEN: a.en + ": on", LabelID: a.id + ": aktif", Type: TypeBool, Level: level, Confirmed: true}
}

func voice(group, segment string, a alarm) CatalogEntry {
	return CatalogEntry{Key: group + ".voice_warning", Group: group, Segment: segment, Path: a.path + ".linkBuzzer",
		LabelEN: a.en + ": voice warning in the cab", LabelID: a.id + ": peringatan suara di kabin",
		Type: TypeBool, Level: LevelBasic, Confirmed: true}
}

// preRecord is the manual's "Pre-Recording" of a DMS or ADAS alert, kept in
// holdtime. (In SPEED and GSENSOR the same field name is the wait before
// alerting.) The camera took 30; Karlo allows up to 30.
func preRecord(group, segment string, a alarm, confirmed bool, note string) CatalogEntry {
	return CatalogEntry{Key: group + ".pre_record_s", Group: group, Segment: segment, Path: a.path + ".holdtime",
		LabelEN: a.en + ": video before the alert", LabelID: a.id + ": rekaman video sebelum alert",
		Type: TypeInt, Unit: "s", Min: ptr(0), Max: ptr(30), Level: LevelAdvanced, Confirmed: confirmed, Note: note}
}

func recordVideo(group, segment string, a alarm) CatalogEntry {
	return CatalogEntry{Key: group + ".record_video", Group: group, Segment: segment, Path: a.path + ".record",
		LabelEN: a.en + ": record a video", LabelID: a.id + ": rekam video",
		Type: TypeBool, Level: LevelAdvanced, Confirmed: true,
		Note: "alert videos are uploaded and stored; more videos cost more data and storage"}
}

package ingest

import (
	"context"
	"encoding/json"
	"log"
	"sort"
	"strconv"
	"time"
)

// A truck's own fuel gauge, read over CAN, is only true while the engine runs.
//
// With the engine off the gauge falls back to a resting value that has nothing
// to do with the tank. On K-9467-BF, 16 November to 15 December 2026, nine in
// ten false readings said 53-56% whatever was in the tank. Split by engine
// state, the readings that could be checked against the level before and after:
//
//	engine running 2 minutes or more    4,649 true       1 false
//	engine running under 2 minutes        470 true      37 false
//	engine off                         10,196 true   1,770 false
//
// Nothing downstream can tell the two apart once engine state is lost, so the
// level is stored as null here, where it is known. Null, not absent: absent is
// a tracker that sent no level, null is one whose level cannot be used. Only
// the level is touched; the position and every other field stay as sent, and
// the history row's _raw still holds the original number.
//
// The tracker's Ignition flag is NOT the test, though it reads like one: on the
// five trucks with engine data it was on for 882 hours and the engine was off
// for 509 of them.
const (
	canFuelKey = "Fuel Level (CAN)"
	canRPMKey  = "Engine Speed (CAN)"

	// metaEngineSince is when the engine last started, kept on the
	// current-state row so the next fix knows how long it has been running.
	// Absent while the engine is off.
	metaEngineSince = "_engine_since"
	// metaFuelNull says why a level was nulled: fuelEngineOff or
	// fuelEngineStarting.
	metaFuelNull       = "_fuel_null"
	fuelEngineOff      = "engine_off"
	fuelEngineStarting = "engine_starting"

	// An engine idles at 550-600 rpm. After it stops, the tracker keeps
	// repeating the last frame it heard, 1-399 rpm, for hours; so "above
	// zero" is not running.
	engineRunRPM = 400.0
	// Between these the engine is running only if the truck is moving: an
	// engine labouring in gear, against the same number held while parked.
	engineLugRPM   = 200.0
	engineLugSpeed = 5.0
	// How long the gauge takes to wake once the engine runs.
	fuelSettle = 2 * time.Minute
	// A silence longer than this and the engine may have stopped and started
	// inside it, so the wait begins again. Running trucks report every 90 s.
	engineGapMax = 10 * time.Minute
)

// engineState is what the last stored fix of a device says about its engine.
type engineState struct {
	at    time.Time
	since time.Time // zero: engine off, or not known to be running
}

// metaNum reads a numeric io value, which arrives as a number or a string.
func metaNum(v any) (float64, bool) {
	switch t := v.(type) {
	case float64:
		return t, true
	case int:
		return float64(t), true
	case json.Number:
		f, err := t.Float64()
		return f, err == nil
	case string:
		f, err := strconv.ParseFloat(t, 64)
		return f, err == nil
	}
	return 0, false
}

func engineRunning(rpm, speed float64) bool {
	return rpm >= engineRunRPM || (rpm >= engineLugRPM && speed > engineLugSpeed)
}

// judgeCANFuel returns the metadata to store for one reading, and the engine
// state after it. The input map is never changed: the batch can be retried.
//
// known is false when the device's last state could not be read. A level is
// nulled only on evidence, so a running engine whose start is unknown, or a
// late fix older than the state held, keeps its level.
func judgeCANFuel(rd Reading, st engineState, known bool) (map[string]any, engineState) {
	rpm, ok := metaNum(rd.Metadata[canRPMKey])
	if !ok {
		return rd.Metadata, st // says nothing about the engine or the gauge
	}

	running := engineRunning(rpm, rd.Speed)
	late := rd.GPSTime.Before(st.at)
	since := time.Time{}
	if running && !late {
		since = st.since
		if since.IsZero() || rd.GPSTime.Sub(st.at) > engineGapMax {
			since = rd.GPSTime
		}
	}

	why := ""
	switch {
	case !running:
		why = fuelEngineOff
	case known && !late && rd.GPSTime.Sub(since) < fuelSettle:
		why = fuelEngineStarting
	}

	md := rd.Metadata
	if _, has := md[canFuelKey]; has && why != "" {
		md = make(map[string]any, len(rd.Metadata)+1)
		for k, v := range rd.Metadata {
			md[k] = v
		}
		md[canFuelKey] = nil
		md[metaFuelNull] = why
	}
	if late {
		return md, st
	}
	return md, engineState{at: rd.GPSTime, since: since}
}

// judgeBatch returns, for each row in the rows' order, the metadata to store
// and the engine state after it. Rows are judged in time order per device
// whatever order they arrived in.
func judgeBatch(rows []Row, states map[string]engineState, known bool) ([]map[string]any, []engineState) {
	out := make([]map[string]any, len(rows))
	after := make([]engineState, len(rows))
	order := make([]int, 0, len(rows))
	for i, r := range rows {
		out[i] = r.Reading.Metadata
		if _, ok := states[r.Reading.IMEI]; ok || sendsEngineSpeed(r) {
			order = append(order, i)
		}
	}
	sort.SliceStable(order, func(a, b int) bool {
		return rows[order[a]].Reading.GPSTime.Before(rows[order[b]].Reading.GPSTime)
	})
	for _, i := range order {
		rd := rows[i].Reading
		out[i], after[i] = judgeCANFuel(rd, states[rd.IMEI], known)
		states[rd.IMEI] = after[i]
	}
	return out, after
}

func sendsEngineSpeed(r Row) bool {
	_, ok := r.Reading.Metadata[canRPMKey]
	return ok
}

// engineStates reads the current engine state of the batch's devices that send
// engine speed. Most devices do not, and a batch without one costs no query.
//
// A failed read never fails the ingest: the readings matter more than the
// mark. It returns false and judgeCANFuel nulls only what it can be sure of.
func (w *Writer) engineStates(ctx context.Context, rows []Row) (map[string]engineState, bool) {
	states := map[string]engineState{}
	var imeis []string
	seen := map[string]bool{}
	for _, r := range rows {
		if sendsEngineSpeed(r) && !seen[r.Reading.IMEI] {
			seen[r.Reading.IMEI] = true
			imeis = append(imeis, r.Reading.IMEI)
		}
	}
	if len(imeis) == 0 {
		return states, true
	}
	rs, err := w.pool.Query(ctx,
		`SELECT imei, time, metadata->>'`+metaEngineSince+`' FROM latest WHERE imei = ANY($1)`, imeis)
	if err != nil {
		log.Printf("ingest: read engine state: %v", err)
		return states, false
	}
	defer rs.Close()
	for rs.Next() {
		var imei string
		var st engineState
		var since *string
		if err := rs.Scan(&imei, &st.at, &since); err != nil {
			log.Printf("ingest: read engine state: %v", err)
			return map[string]engineState{}, false
		}
		if since != nil {
			if t, err := time.Parse(time.RFC3339, *since); err == nil {
				st.since = t
			}
		}
		states[imei] = st
	}
	if err := rs.Err(); err != nil {
		log.Printf("ingest: read engine state: %v", err)
		return map[string]engineState{}, false
	}
	return states, true
}

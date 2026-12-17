package tracker

import (
	"reflect"
	"strings"
	"testing"
)

func TestParseParams(t *testing.T) {
	for reply, want := range map[string]map[string]string{
		"Param ID:10000 Value:180;10050:90":   {"10000": "180", "10050": "90"}, // as answered by 352016700082894
		"Param ID:10000 Value:60":             {"10000": "60"},
		"Param ID:10000 Value:180;10050:":     {"10000": "180"},
		"Param ID:10000 Value:ERR;10050:90\r": {"10050": "90"},
		"New value 10000:60;":                 {},
		"":                                    {},
	} {
		if got := parseParams(reply); !reflect.DeepEqual(got, want) {
			t.Errorf("%q: got %v, want %v", reply, got, want)
		}
	}
}

// Nothing the catalog offers may reach the parameters that cut a tracker off.
func TestCatalogNeverTouchesServerOrFOTA(t *testing.T) {
	for _, c := range catalogs {
		for _, id := range c.parameters() {
			if neverWritable(id) {
				t.Errorf("%s offers %d", c.Model, id)
			}
		}
	}
	if !neverWritable(2004) || !neverWritable(13000) || neverWritable(10000) || neverWritable(45120) {
		t.Error("neverWritable covers 2000-2999 and 13000-13999 only")
	}
}

func TestToTracker(t *testing.T) {
	c, _ := CatalogFor("fmb150")
	got, err := c.toTracker(map[string]any{"report.moving_interval_s": 60.0, "can.fuel_consumed": true})
	if want := map[int]int{10050: 60, 10150: 60, 10250: 60, 45120: 1}; err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v %v, want %v", got, err, want)
	}
	for _, bad := range []map[string]any{
		{"report.moving_interval_s": 0.0},
		{"report.moving_interval_s": 2592001.0},
		{"report.moving_interval_s": 60.5},
		{"report.moving_interval_s": "60"},
		{"can.fuel_consumed": 1.0},
		{"server.address": 1.0},
	} {
		if _, err := c.toTracker(bad); err == nil {
			t.Errorf("%v was accepted", bad)
		}
	}
	for model, key := range map[string]string{"FMB920": "can.fuel_consumed", "FMB003": "report.moving_interval_s"} {
		c, _ := CatalogFor(model)
		if _, err := c.toTracker(map[string]any{key: true}); err == nil {
			t.Errorf("%s accepted %s", model, key)
		}
	}
}

// Different values per network have no single value.
func TestFromTrackerMixed(t *testing.T) {
	e := movingInterval(true)
	if v := e.fromTracker(map[string]string{"10050": "90", "10150": "90", "10250": "90"}); v != 90 {
		t.Errorf("same on every network: %v", v)
	}
	if v := e.fromTracker(map[string]string{"10050": "90", "10150": "300", "10250": "90"}); v != nil {
		t.Errorf("roaming differs: %v", v)
	}
}

// run plays results against a write of 10050=60 and returns the commands sent.
func run(tr *target, results ...[2]string) []string {
	var sent []string
	for _, r := range results {
		sent = append(sent, tr.command())
		tr.advance(r[0], r[1])
	}
	return sent
}

func write60() *target {
	return &target{kind: KindWrite, step: stepRead, status: statusPending, want: map[string]int{"10050": 60}, params: []int{10050}}
}

func TestWriteSteps(t *testing.T) {
	old, set, now := [2]string{"replied", "Param ID:10050 Value:90"}, [2]string{"replied", "New value 10050:60;"}, [2]string{"replied", "Param ID:10050 Value:60"}
	silent, away := [2]string{"no_reply", ""}, [2]string{"not_connected", ""}
	get, put := "getparam 10050", "setparam 10050:60"
	for name, c := range map[string]struct {
		results  [][2]string
		sent     []string
		status   string
		attempts int
		err      string
	}{
		"changed":                     {[][2]string{old, set, now}, []string{get, put, get}, statusDone, 0, ""},
		"already had it":              {[][2]string{now}, []string{get}, statusDone, 0, ""},
		"waits while not connected":   {[][2]string{away, away, {"busy", ""}, old, set, now}, []string{get, get, get, get, put, get}, statusDone, 0, ""},
		"silent write had been taken": {[][2]string{old, silent, now}, []string{get, put, get}, statusDone, 1, ""},
		"silent write was lost":       {[][2]string{old, silent, old, set, now}, []string{get, put, get, put, get}, statusDone, 2, ""},
		"never answers":               {[][2]string{silent, silent, silent, silent, silent}, []string{get, get, get, get, get}, statusFailed, 5, "did not answer"},
		"never takes it": {[][2]string{old, set, old, set, old, set, old, set, old, set, old},
			[]string{get, put, get, put, get, put, get, put, get, put, get}, statusFailed, 5, "still reports the old values"},
		"wrong model": {[][2]string{{"replied", "Param ID:10050 Value:"}}, []string{get}, statusFailed, 0, "no value for parameter 10050"},
		"not allowed": {[][2]string{{"refused", "this IMEI is not in command.imeis"}}, []string{get}, statusFailed, 0, "not in command.imeis"},
	} {
		tr := write60()
		sent := run(tr, c.results...)
		if !reflect.DeepEqual(sent, c.sent) || tr.status != c.status || tr.attempts != c.attempts ||
			!strings.Contains(tr.lastErr, c.err) || (c.err == "") != (tr.lastErr == "") {
			t.Errorf("%s: sent %q, %s after %d attempts (%s)", name, sent, tr.status, tr.attempts, tr.lastErr)
		}
	}
}

// The first values read stay the "before", whatever is read later.
func TestBeforeIsKept(t *testing.T) {
	tr := write60()
	run(tr, [2]string{"replied", "Param ID:10050 Value:90"}, [2]string{"replied", "ok"}, [2]string{"replied", "Param ID:10050 Value:60"})
	if tr.before["10050"] != "90" || tr.after["10050"] != "60" {
		t.Errorf("before %v after %v", tr.before, tr.after)
	}
}

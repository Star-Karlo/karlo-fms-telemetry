package ingest

import (
	"math"
	"testing"
	"time"
)

// kmNorth is the latitude change of one kilometre.
const kmNorth = 1 / 111.19492664

func at(s string) time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return t
}

func TestTrackKm(t *testing.T) {
	start := at("2026-12-20T08:00:00+07:00")
	p := func(sec int, km float64) trackPoint {
		return trackPoint{Time: start.Add(time.Duration(sec) * time.Second), Lat: -7 + km*kmNorth, Lon: 110, InDay: sec >= 0}
	}
	for name, tc := range map[string]struct {
		pts  []trackPoint
		want float64
	}{
		"no points":                          {nil, 0},
		"one point":                          {[]trackPoint{p(0, 0)}, 0},
		"a point every 5 minutes at 60 km/h": {[]trackPoint{p(0, 0), p(300, 5), p(600, 10), p(900, 15)}, 15},
		"a jump away and back keeps the real driving": {[]trackPoint{p(0, 0), p(60, 1), p(120, 200), p(180, 3)}, 3},
		"a jump, then back after two hours":           {[]trackPoint{p(0, 0), p(60, 200), p(7200, 3)}, 3},
		"far away at the same second":                 {[]trackPoint{p(0, 0), p(0, 50), p(60, 1)}, 1},
		"the same point twice":                        {[]trackPoint{p(0, 0), p(60, 1), p(60, 1), p(120, 2)}, 2},
		"26 hours without GPS, 5.8 km further":        {[]trackPoint{p(0, 0), p(26*3600, 5.8)}, 5.8},
		"the step over midnight, not the day before":  {[]trackPoint{p(-600, -10), p(-300, -5), p(0, 0), p(300, 5)}, 10},
		"a jump just before midnight":                 {[]trackPoint{p(-300, -5), p(-10, 200), p(300, 5)}, 10},
	} {
		t.Run(name, func(t *testing.T) {
			if got := trackKm(tc.pts); math.Abs(got-tc.want) > 0.001 {
				t.Errorf("got %.3f km, want %.3f", got, tc.want)
			}
		})
	}
}

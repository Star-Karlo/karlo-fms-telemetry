package dashcam

import (
	"testing"
	"time"
)

// VSS refuses a query range spanning three calendar dates (10078). The sweep
// window must stay within two at every time of day, and still reach now.
func TestEvidenceWindowStaysWithinTwoDates(t *testing.T) {
	day := time.Date(2026, 12, 10, 0, 0, 0, 0, wib)
	for m := 0; m < 24*60; m += 5 {
		now := day.Add(time.Duration(m) * time.Minute)
		from, to := evidenceWindow(now, 24*time.Hour)
		fy, fm, fd := from.Date()
		ty, tm, td := to.Date()
		dates := int(time.Date(ty, tm, td, 0, 0, 0, 0, wib).Sub(time.Date(fy, fm, fd, 0, 0, 0, 0, wib)).Hours()/24) + 1
		if dates > 2 {
			t.Fatalf("at %s the window %s .. %s spans %d dates", now.Format("15:04"), from, to, dates)
		}
		if to.Before(now) || !from.Equal(now.Add(-24*time.Hour)) {
			t.Fatalf("at %s the window %s .. %s does not cover the look-back up to now", now.Format("15:04"), from, to)
		}
	}
	// Before 22:00 the forward buffer is the full 2 h.
	now := day.Add(14 * time.Hour)
	if _, to := evidenceWindow(now, 24*time.Hour); !to.Equal(now.Add(2 * time.Hour)) {
		t.Fatalf("at 14:00 to = %s, want 16:00", to)
	}
	// From UTC input too: 15:30 UTC is 22:30 WIB, so the buffer stops at 23:59:59.
	_, to := evidenceWindow(time.Date(2026, 12, 10, 15, 30, 0, 0, time.UTC), 24*time.Hour)
	if want := time.Date(2026, 12, 10, 23, 59, 59, 0, wib); !to.Equal(want) {
		t.Fatalf("at 22:30 WIB to = %s, want %s", to, want)
	}
}

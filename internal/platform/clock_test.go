package platform

import (
	"strings"
	"testing"
)

// TestMonotonicClockKeepsTheMonotonicReading checks what MonotonicClock is
// for: the times it returns carry Go's monotonic reading (time.Time.String
// ends them with "m=±<value>"), so the index sync's durations do not follow
// changes of the wall clock; RealClock's UTC times carry none, which is why
// the sync is not timed with it.
func TestMonotonicClockKeepsTheMonotonicReading(t *testing.T) {
	if got := (MonotonicClock{}).Now().String(); !strings.Contains(got, " m=") {
		t.Fatalf("MonotonicClock.Now() = %s, want a monotonic reading", got)
	}
	if got := (RealClock{}).Now().String(); strings.Contains(got, " m=") {
		t.Fatalf("RealClock.Now() = %s, want no monotonic reading (UTC)", got)
	}
}

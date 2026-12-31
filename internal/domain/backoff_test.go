package domain

import (
	"math"
	"testing"
	"time"
)

// TestBackoff pins the one capped doubling of the retries: base doubled
// doublings times, never above limit, for the three callers' constants (the
// watch of the index, a sync that lost a race, an idle maintenance run that
// failed) and at the edges: no doubling, a count that would overflow a
// shift, a base at or above the cap, and a base that is not positive, which
// comes back as it is.
func TestBackoff(t *testing.T) {
	s, m, ms := time.Second, time.Minute, time.Millisecond
	for _, tc := range []struct {
		name        string
		base, limit time.Duration
		doublings   []int
		want        []time.Duration
	}{
		{"index watch, one second", s, m, []int{-1, 0, 1, 2, 3, 4, 5, 6, 7, 999}, []time.Duration{s, s, 2 * s, 4 * s, 8 * s, 16 * s, 32 * s, 60 * s, 60 * s, 60 * s}},
		{"index watch, five seconds", 5 * s, m, []int{0, 1, 2, 3, 4}, []time.Duration{5 * s, 10 * s, 20 * s, 40 * s, 60 * s}},
		{"index watch, a cap at the interval", 30 * s, 30 * s, []int{0, 1, 2}, []time.Duration{30 * s, 30 * s, 30 * s}},
		{"sync", 100 * ms, 6400 * ms, []int{0, 1, 2, 3, 4, 5, 6, 7, 98}, []time.Duration{100 * ms, 200 * ms, 400 * ms, 800 * ms, 1600 * ms, 3200 * ms, 6400 * ms, 6400 * ms, 6400 * ms}},
		{"idle maintenance", m, time.Hour, []int{0, 1, 2, 3, 4, 5, 6, 7, 1 << 20}, []time.Duration{m, 2 * m, 4 * m, 8 * m, 16 * m, 32 * m, 60 * m, 60 * m, 60 * m}},
		{"a base above the cap", 2 * m, m, []int{0, 3}, []time.Duration{m, m}},
		{"no overflow under the largest cap", 1, math.MaxInt64, []int{62, 63, 64, math.MaxInt}, []time.Duration{1 << 62, math.MaxInt64, math.MaxInt64, math.MaxInt64}},
		{"no overflow from a second either", s, math.MaxInt64, []int{33, 34, 999}, []time.Duration{s << 33, math.MaxInt64, math.MaxInt64}},
		{"a base of zero", 0, m, []int{0, 5}, []time.Duration{0, 0}},
		{"a negative base", -s, m, []int{0, 5}, []time.Duration{-s, -s}},
	} {
		for i, n := range tc.doublings {
			if got := Backoff(tc.base, tc.limit, n); got != tc.want[i] {
				t.Errorf("%s: Backoff(%v, %v, %d) = %v, want %v", tc.name, tc.base, tc.limit, n, got, tc.want[i])
			}
		}
	}
}

// TestErrHeadTxMissingText pins the text of the class of a HEAD file that
// names no transaction file of its stream: the git adapter's readers wrap
// it, and the text is the one the adapter's own sentinel had.
func TestErrHeadTxMissingText(t *testing.T) {
	if got := ErrHeadTxMissing.Error(); got != "stream tx missing" {
		t.Fatalf("ErrHeadTxMissing = %q", got)
	}
}

package gitrepo

import (
	"testing"
	"time"
)

// fixedBackoff replicates the pre-jitter exponential schedule (base<<attempt)
// so we can benchmark the wait pattern alone, without the surrounding git ops.
func fixedBackoff(attempt int) time.Duration {
	return casBackoffBase * time.Duration(1<<attempt)
}

// BenchmarkFixedBackoffSchedule measures the worst-case cumulative wait of
// one write under the pre-jitter exponential schedule. A write makes
// casMaxRetries attempts and sleeps between them, so casMaxRetries-1 times.
//
// Nothing sleeps: its number is the worst_us metric, the total wait, while
// ns/op only times the arithmetic. It is not in bench/gate.conf.
func BenchmarkFixedBackoffSchedule(b *testing.B) {
	b.ReportAllocs()
	var total time.Duration
	for i := 0; i < b.N; i++ {
		total = 0
		for attempt := 0; attempt < casMaxRetries-1; attempt++ {
			total += fixedBackoff(attempt)
		}
	}
	b.ReportMetric(float64(total.Microseconds()), "worst_us")
}

// BenchmarkJitteredBackoffSchedule measures the cumulative wait of one write
// that uses every attempt, with full jitter; on average this is half the fixed
// schedule.
//
// Nothing sleeps: sample_us is the total wait of the last iteration, one
// random sample, while ns/op times the arithmetic and the random draws. It
// is not in bench/gate.conf.
func BenchmarkJitteredBackoffSchedule(b *testing.B) {
	b.ReportAllocs()
	var total time.Duration
	for i := 0; i < b.N; i++ {
		total = 0
		for attempt := 0; attempt < casMaxRetries-1; attempt++ {
			total += jitteredBackoff(attempt)
		}
	}
	b.ReportMetric(float64(total.Microseconds()), "sample_us")
}

// TestCASWaitIsBounded pins the longest time a write can spend waiting for
// other writers: casMaxRetries attempts with a full-jitter sleep below
// casBackoffBase<<attempt between them. The README states five attempts, and
// the wiki (Concepts: Transactions and TxV3, Performance: Write Throughput)
// 375 ms and five attempts; change them together with these constants.
func TestCASWaitIsBounded(t *testing.T) {
	t.Parallel()
	var worst time.Duration
	for attempt := 0; attempt < casMaxRetries-1; attempt++ {
		worst += fixedBackoff(attempt)
		for i := 0; i < 1000; i++ {
			if d := jitteredBackoff(attempt); d < 0 || d >= fixedBackoff(attempt) {
				t.Fatalf("jitteredBackoff(%d) = %v, want [0, %v)", attempt, d, fixedBackoff(attempt))
			}
		}
	}
	if casMaxRetries != 5 || worst != 375*time.Millisecond {
		t.Fatalf("%d attempts with at most %v of sleep; the documentation says 5 attempts and 375 ms", casMaxRetries, worst)
	}
}

//go:build !unix

package bench

import "os"

// peakRSS returns 0: a platform without unix resource usage does not
// report the peak resident memory of a process, so the CLI benchmarks
// report a peak-rss-B/op of 0 there.
func peakRSS(*os.ProcessState) float64 { return 0 }

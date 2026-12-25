//go:build unix

package bench

import (
	"os"
	"runtime"
	"syscall"
)

// peakRSS returns the peak resident memory of a finished process in bytes,
// from its resource usage (ru_maxrss, which macOS reports in bytes and the
// other systems in kilobytes), or 0 when the usage is not available.
func peakRSS(state *os.ProcessState) float64 {
	usage, ok := state.SysUsage().(*syscall.Rusage)
	if !ok || usage == nil {
		return 0
	}
	if runtime.GOOS == "darwin" {
		return float64(usage.Maxrss) // bytes
	}
	return float64(usage.Maxrss) * 1024 // kilobytes elsewhere
}

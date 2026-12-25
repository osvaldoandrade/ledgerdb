//go:build windows

package cli

// Windows cannot remove a test's temporary repository while a cached
// repository handle keeps its pack files open: close them after every
// operation (production keeps them open between operations). It runs when
// the package initializes, before any test and so before testDeps reads
// testCloseIdle.
func init() { testCloseIdle = true }

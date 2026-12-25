//go:build windows

package gitrepo

// init makes the handles of testRuntime close their pack files after every
// operation: Windows cannot remove a test's temporary repository while a
// cached repository handle keeps its pack files open (production keeps them
// open between operations).
//
// It sets the switch for the whole test binary, before any test runs, so
// every test sees the same setting, as every operation of a process does;
// the switch is atomic besides.
func init() { testRuntime.SetClosePackFilesWhenIdle(true) }

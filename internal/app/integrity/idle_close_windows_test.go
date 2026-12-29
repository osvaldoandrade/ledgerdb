//go:build windows

package integrity_test

// init makes the handles of gitRuntime close their pack files after every
// operation, before any test runs: Windows cannot remove a test's temporary
// repository while a cached handle keeps its pack files open. Production
// keeps them open between operations.
func init() { gitRuntime.SetClosePackFilesWhenIdle(true) }

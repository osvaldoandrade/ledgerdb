//go:build windows

package integrity_test

// Windows cannot remove a test's temporary repository while a cached
// repository handle keeps its pack files open: close them after every
// operation (production keeps them open between operations).
func init() { gitRuntime.SetClosePackFilesWhenIdle(true) }

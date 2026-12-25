//go:build windows

package cli

// Windows cannot remove a test's temporary repository while a cached
// repository handle keeps its pack files open: close them after every
// operation (production keeps them open between operations).
func init() { testProcess.git.SetClosePackFilesWhenIdle(true) }

//go:build windows

package ledgerdbsdk

// init makes the git runtime of the test process close the pack files of
// its repository handles after every operation. Windows cannot remove a
// test's temporary repository while a cached handle keeps its pack files
// open (production keeps them open between operations).
//
// Why an init: every test needs it, and the runtime it switches is the one
// every client of the process shares (process), as in production; it is
// set before any test runs, through an atomic switch of the runtime.
func init() { process().Git.SetClosePackFilesWhenIdle(true) }

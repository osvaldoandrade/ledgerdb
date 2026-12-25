package cli

// newTestDeps makes the dependencies a test runs commands on: those of a new
// process of the composition root (internal/wire), whose repository handles
// close their pack files whenever an operation releases them when closeIdle
// is set, and the function that closes that process. TestMain (main_test.go,
// of the external test package) sets it before any test runs: internal/wire
// imports this package, so the tests of this package cannot import it.
//
// Invariants: written once, by SetTestDeps before m.Run, and only read
// after; every call makes a new process.
var newTestDeps func(closeIdle bool) (Deps, func())

// SetTestDeps installs f as newTestDeps. Only TestMain calls it, before any
// test runs.
func SetTestDeps(f func(closeIdle bool) (Deps, func())) { newTestDeps = f }

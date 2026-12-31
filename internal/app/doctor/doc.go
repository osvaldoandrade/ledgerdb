// Package doctor diagnoses the health of a LedgerDB repository: refs,
// manifest, object database growth, stale locks, git configuration, remote
// divergence, index sidecar lag and maintenance history.
//
// A diagnosis gathers facts through read-only ports (RepoInspector,
// SidecarProbe), then grades each fact into a Check with a status, a
// message and, when there is something an operator can do about it, a
// Remedy. Grading is pure: the messages operators read and the statuses
// scripts act on follow from the facts alone, and the characterization tests
// pin every one of them. The words that tell an operator what to run are in
// one table (remedyHints), so that a check names its remedy by a code and
// every driver prints the same hint.
//
// A Service is bound to one repository, the path NewService takes first,
// which the driver resolved; its inspector is bound to the same repository.
//
// Concurrency: a Service holds only its repository path and its ports and
// never changes them, so it is safe for concurrent use whenever they are.
package doctor

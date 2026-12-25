// Package paths turns the repository path a use case receives from its
// caller into the one path every adapter works with: absolute and cleaned.
//
// Invariants: every use case resolves its repository path here first, so a
// blank path fails the same way everywhere (ErrRepoPathRequired, which the
// CLI matches by identity) and two spellings of one path reach the adapters
// as one string.
// Concurrency: no state; safe from any goroutine.
// Why a package of its own: the use case packages share the rule but must
// not import each other for it.
package paths

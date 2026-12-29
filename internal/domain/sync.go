package domain

import (
	"fmt"
	"strings"
)

// ConflictPolicy decides what a sync does with a document changed both
// locally and remotely since the two histories diverged. It is part of the
// user-facing contract: the CLI flag --on-conflict and the Go SDK take these
// exact strings.
//
// Invariants: only the three values below are policies; ParseConflictPolicy
// is the one way in from user input.
// Concurrency: a string value; safe to share.
type ConflictPolicy string

const (
	// ConflictFail stops the sync with a *SyncConflictError. Local main is
	// left untouched and its tip is also saved under refs/ledgerdb/conflicts/,
	// so nothing is lost whatever the caller decides next.
	ConflictFail ConflictPolicy = "fail"
	// ConflictTheirs keeps the remote version of every conflicting document
	// and replays the rest of the local work; the local versions stay
	// reachable from the conflicts ref.
	ConflictTheirs ConflictPolicy = "theirs"
	// ConflictOurs replays the non-conflicting local work, then writes a new
	// transaction on top of the remote head of every conflicting document
	// with its local final state, so each stream keeps a valid hash chain.
	ConflictOurs ConflictPolicy = "ours"
)

// ParseConflictPolicy reads a policy as a user typed it. Case and
// surrounding space do not matter, and the empty string means ConflictFail,
// the only policy that never rewrites a document on its own.
//
// Errors: anything else fails with an error that wraps
// ErrInvalidConflictPolicy and quotes the value as given.
// Concurrency: pure; safe from any goroutine.
//
// Time: O(n) | Space: O(1), O(n) when value holds an upper-case letter (case
// folding copies it) or on error, where n is len(value).
func ParseConflictPolicy(value string) (ConflictPolicy, error) {
	p := ConflictPolicy(strings.ToLower(strings.TrimSpace(value)))
	switch p {
	case "":
		return ConflictFail, nil
	case ConflictFail, ConflictTheirs, ConflictOurs:
		return p, nil
	}
	return "", fmt.Errorf("%w: %q", ErrInvalidConflictPolicy, value)
}

// SyncOptions configures one synchronisation of a repository with its
// origin. The zero value is a valid request: fail on conflicts, three
// attempts, fetch before pushing.
//
// Concurrency: a plain value; every copy is independent.
type SyncOptions struct {
	// OnConflict is applied to documents changed on both sides; empty means
	// ConflictFail.
	OnConflict ConflictPolicy
	// MaxAttempts bounds the fetch→integrate→push cycles retried when origin
	// moves between fetch and push; zero or less means 3.
	MaxAttempts int
	// PushFirst tries a plain fast-forward push before fetching. Writers that
	// fetched right before writing are usually one commit ahead of origin, so
	// this saves a round trip; a rejected push falls back to the full cycle.
	PushFirst bool
	// HistoryMode is the history mode of the repository, which the commits a
	// sync writes follow: an "ours" resolution names the remote head as its
	// parent and a file of its own only in the append mode, and a conflict
	// error explains the amend mode. Any value but HistoryModeAmend is
	// append. The composition root sets it from the same setting it builds
	// the document writes with.
	HistoryMode HistoryMode
}

// SyncResult reports what one synchronisation did, for the CLI's output and
// the SDK's callers. Heads are full hexadecimal commit hashes, or empty when
// the branch did not exist.
//
// Concurrency: a plain value, read-only once returned; safe to share.
type SyncResult struct {
	// Remote is false when the repository has no origin; nothing else ran.
	Remote bool
	// Fetched reports that origin's main was fetched at least once.
	Fetched bool
	// LocalHeadBefore is local main when the sync started.
	LocalHeadBefore string
	// LocalHead is local main when the sync ended.
	LocalHead string
	// RemoteHead is origin's main as last seen, after a push when one ran.
	RemoteHead string
	// FastForwarded reports that local main moved to origin's main without
	// rewriting anything.
	FastForwarded bool
	// Replayed counts local commits rewritten on top of origin's main.
	Replayed int
	// Pushed reports that origin's main moved to local main.
	Pushed bool
	// Attempts counts the fetch→integrate→push cycles that ran.
	Attempts int
	// Resolution is the policy applied to Conflicts (theirs or ours); empty
	// when the sync had no conflicts.
	Resolution ConflictPolicy
	// Conflicts lists the documents changed on both sides, if any.
	Conflicts []SyncConflict
	// ConflictsRef names the ref that keeps the local tip of a sync that had
	// conflicts, under refs/ledgerdb/conflicts/.
	ConflictsRef string
}

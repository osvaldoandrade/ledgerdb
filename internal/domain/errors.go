package domain

import (
	"errors"
	"fmt"
	"strings"
)

// ErrDocNotFound reports a document that has no stream, or whose stream has
// no HEAD. The document use cases return it unwrapped, and the stores return
// it for a stream or a file that does not exist; the CLI maps it to "not
// found" (exit 3) and the SDK to its ErrNotFound, and both print its text,
// which never changes.
var ErrDocNotFound = errors.New("document not found")

// ErrInvalidCollectionName rejects a collection name that is not one
// portable path component (IsValidCollectionName). The document and the
// collection use cases return it unwrapped, before any port is called; the
// CLI reports it as invalid input (exit 2) and prints its text.
var ErrInvalidCollectionName = errors.New("invalid collection name")

// ErrHeadChanged reports a write that lost a race with another writer: the
// document's stream HEAD is no longer the one the write chained to or
// expected (optimistic concurrency), or refs/heads/main kept moving through
// every attempt. It is also what an append-mode write gets whose
// transaction would take the file of one the stream already holds (two
// transactions of one operation stamped in the same nanosecond): the write
// must be built again, on the stream as it is and with a later stamp.
// Nothing was written and retrying can succeed; the CLI maps it to a
// retryable conflict and the SDK exports it as is.
var ErrHeadChanged = errors.New("stream head changed")

// ErrSyncConflict reports that local and remote history cannot be integrated
// automatically: a push was rejected because the remote is ahead, a sync
// found documents changed on both sides (a *SyncConflictError), or a sync
// met histories it cannot replay: local merge commits, or a local and a
// remote main with several merge bases, both made outside LedgerDB (the
// git adapter wraps this sentinel with the reason). It is not retryable as
// is: the caller must run a sync, choose a conflict resolution or, for a
// history that cannot be replayed, make it linear first; no conflict
// policy resolves that last case.
var ErrSyncConflict = errors.New("remote ahead; sync required")

// ErrRemoteChanged reports that the remote main kept moving while a sync was
// integrating and pushing, more times than the retry budget allows. Nothing
// was lost; running the sync again is safe.
var ErrRemoteChanged = errors.New("remote changed during sync; retry")

// ErrRefChanged reports a lost compare-and-swap on a ref: another writer
// moved it, or holds its lock, between the read and the update. Nothing was
// written and retrying can succeed; the CLI maps it to a retryable conflict.
// Its text is the one git tooling uses for the same failure, and adapters
// keep the text of the error they return, so callers see what they always
// saw.
var ErrRefChanged = errors.New("reference has changed concurrently")

// ErrDurabilityUnknown reports a write that is committed, so that every
// reader sees it, but whose last flush to the device failed: the ref moved,
// and after a power loss it may read as it did before. It is not a failed
// write: whoever returns it returns what the write committed beside it (the
// commit, the transaction), and a caller that got it must not run the write
// again, which would apply it a second time. It matches neither
// ErrRefChanged nor any error a caller retries.
//
// The git adapter returns it wrapped, behind the step that failed and in
// front of its cause; the CLI reports it as a fault (exit 1) that is not
// retryable, with the commit in the details of the error, and its text
// never changes.
var ErrDurabilityUnknown = errors.New("write committed, durability unknown: the ref moved but its flush to disk failed")

// ErrHeadTxMissing is the class of a damaged stream or state entry: its
// HEAD file names no transaction file of its own directory. The file is not
// there, or what HEAD holds is not "tx/<file name>" and could name a file
// of another stream. It is a fault of the repository, not of the caller's
// input, and not a missing document: `integrity verify` reports the stream.
//
// The git adapter wraps it (errors.Is), each reader with the text it always
// gave the failure; a read of a document whose state entry is damaged this
// way still answers through the stream.
var ErrHeadTxMissing = errors.New("stream tx missing")

// ErrInvalidConflictPolicy rejects an unknown --on-conflict value.
// ParseConflictPolicy returns it wrapped, with the value.
var ErrInvalidConflictPolicy = errors.New("invalid conflict policy (use fail, theirs or ours)")

// ErrRepoBusy reports that the repository lock could not be taken before
// the deadline: maintenance holds it exclusively, or writers hold it while
// maintenance waits. Nothing was changed; running the operation again is
// safe.
var ErrRepoBusy = errors.New("repository is busy (maintenance or another writer holds the lock)")

// ErrFormatAmbiguous reports that the sampled documents do not share one
// stream format (collections disagree, or one collection mixes flat and
// sharded streams), so no layout can be inferred without hiding documents.
// The repository needs an explicit db.yaml.
var ErrFormatAmbiguous = errors.New("stream format is ambiguous")

// ErrInvalidPrune rejects a prune expiry that git does not read as a date.
var ErrInvalidPrune = errors.New("invalid prune expiry")

// ErrRepoPathRequired reports a blank repository path. A driver binds a
// blank path as it is (it never makes one absolute: that would name the
// working directory), and the use case bound to it returns this error
// itself, from RequireRepoPath, at the point where it checks its arguments.
// The CLI matches it with errors.Is to report invalid input (exit 2), and
// prints its text, which never changes.
var ErrRepoPathRequired = errors.New("repo path is required")

// RequireRepoPath is the check a use case makes of the repository path it is
// bound to: ErrRepoPathRequired itself when repoPath is blank (empty, or
// white space only as strings.TrimSpace defines it, Unicode spaces
// included), nil otherwise.
//
// Concurrency: pure; safe from any goroutine.
// Why a pure check and not a resolution: the driver resolved the path once,
// before it built the use case; the use case only keeps the place, among its
// own checks, where a blank path is reported.
//
// Time: O(n) | Space: O(1), where n is len(repoPath).
func RequireRepoPath(repoPath string) error {
	if strings.TrimSpace(repoPath) == "" {
		return ErrRepoPathRequired
	}
	return nil
}

// ErrInvalidSQL reports SQL that the SQLite sidecar cannot run as written: a
// syntax error, a table, column or function that does not exist, or more
// statements than the operation takes. It is the caller's mistake, not a
// fault of the sidecar: the CLI maps it to a validation error (exit 2), while
// a sidecar that is missing or is not a database stays an internal error.
//
// The sidecar adapter wraps it in front of the detail, so a caller reads
// "invalid SQL: <SQLite's message>" and errors.Is still matches.
var ErrInvalidSQL = errors.New("invalid SQL")

// SyncConflict identifies one document (or, for paths outside the document
// layout, one tree path) changed both locally and remotely since the
// histories diverged.
//
// Invariants: the sync always sets Stream. It takes Collection and DocID from
// the head transaction of the stream on either side when one can be read,
// and leaves them empty for paths outside the document layout.
// Concurrency: a plain value; every copy is independent.
type SyncConflict struct {
	Collection string
	DocID      string
	// Stream is the stream directory relative to the documents/ and state/
	// roots (e.g. "users/ab/cd/DOC_<hash>"), or the full path for entries
	// outside the document layout.
	Stream string
}

// Label returns the short name of the conflict that the sync error and the
// CLI print: "<collection>/<doc id>" when both are known, the stream path
// otherwise, even when one of the two is set.
//
// Concurrency: pure; safe from any goroutine.
func (c SyncConflict) Label() string {
	if c.Collection != "" && c.DocID != "" {
		return c.Collection + "/" + c.DocID
	}
	return c.Stream
}

// SyncConflictError is returned when a sync stops on conflicts, under the
// policy ConflictFail. The local tip is preserved under Ref, so no local
// commit is lost even if main is later rebuilt from the remote.
//
// Invariants: errors.Is matches ErrSyncConflict through Unwrap, and
// errors.As finds the *SyncConflictError behind any wrapping, so callers get
// the conflicts back. The heads are full hexadecimal commit hashes and stay
// out of the message.
// Concurrency: read-only once returned; safe to read from any goroutine.
type SyncConflictError struct {
	Conflicts  []SyncConflict
	Ref        string
	LocalHead  string
	RemoteHead string
	// AmendMode reports a repository in the amend history mode. Its commits
	// have no parent, so a sync cannot tell whether origin changed a document
	// the local side updated: every local update of a document the remote
	// holds in another version is a conflict.
	AmendMode bool
}

// maxConflictLabels bounds the labels a sync conflict message lists; the rest
// is summed up as "and N more", so the message of a large conflict stays one
// readable line.
const maxConflictLabels = 5

// Error returns the message `ledgerdb sync` ends with, in a fixed order: the
// count, at most maxConflictLabels labels and "and N more", the ref that
// keeps the local commits, how to resolve, and the amend mode hint.
//
// Guarantees: the list is left out when there is no conflict; Conflicts is
// not modified. Deliberate compatibility: labels are listed as they are, so a
// conflict without label leaves an empty item ("(, db.yaml)").
// Concurrency: read-only; safe from any goroutine.
//
// Time: O(m) | Space: O(m), where m is the length of the message, bounded by
// maxConflictLabels labels.
func (e *SyncConflictError) Error() string {
	labels := make([]string, 0, maxConflictLabels)
	for i, conflict := range e.Conflicts {
		if i == maxConflictLabels {
			labels = append(labels, fmt.Sprintf("and %d more", len(e.Conflicts)-maxConflictLabels))
			break
		}
		labels = append(labels, conflict.Label())
	}
	msg := fmt.Sprintf("sync conflict: %d document(s) changed both locally and remotely", len(e.Conflicts))
	if len(labels) > 0 {
		msg += " (" + strings.Join(labels, ", ") + ")"
	}
	if e.Ref != "" {
		msg += "; local commits preserved at " + e.Ref
	}
	msg += "; resolve with `ledgerdb sync --on-conflict theirs|ours`"
	if e.AmendMode {
		msg += "; history mode amend makes commits without parent, so every update of a document the remote already has conflicts: use append mode for a repository that syncs"
	}
	return msg
}

// Unwrap returns ErrSyncConflict, so that errors.Is(err, ErrSyncConflict)
// matches every sync that stopped on conflicts, however it was wrapped.
//
// Concurrency: read-only; safe from any goroutine.
func (e *SyncConflictError) Unwrap() error {
	return ErrSyncConflict
}

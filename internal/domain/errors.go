package domain

import (
	"errors"
	"fmt"
	"strings"
)

var ErrHeadChanged = errors.New("stream head changed")

// ErrSyncConflict reports that local and remote history cannot be integrated
// automatically: a push was rejected because the remote is ahead, or a sync
// found documents changed on both sides. It is not retryable as is; the
// caller must run a sync or choose a conflict resolution.
var ErrSyncConflict = errors.New("remote ahead; sync required")

// ErrRemoteChanged reports that the remote main kept moving while a sync was
// integrating and pushing, more times than the retry budget allows. Nothing
// was lost; running the sync again is safe.
var ErrRemoteChanged = errors.New("remote changed during sync; retry")

// ErrInvalidConflictPolicy rejects an unknown --on-conflict value.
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

// SyncConflict identifies one document (or, for paths outside the document
// layout, one tree path) changed both locally and remotely since the
// histories diverged.
type SyncConflict struct {
	Collection string
	DocID      string
	// Stream is the stream directory relative to the documents/ and state/
	// roots (e.g. "users/ab/cd/DOC_<hash>"), or the full path for entries
	// outside the document layout.
	Stream string
}

// Label is a short human-readable name for the conflict.
func (c SyncConflict) Label() string {
	if c.Collection != "" && c.DocID != "" {
		return c.Collection + "/" + c.DocID
	}
	return c.Stream
}

// SyncConflictError is returned when a sync stops on conflicts. The local tip
// is preserved under Ref, so no local commit is lost even if main is later
// rebuilt from the remote.
type SyncConflictError struct {
	Conflicts  []SyncConflict
	Ref        string
	LocalHead  string
	RemoteHead string
	// AmendMode reports a repository in the amend history mode. Its commits
	// have no parent, so sync cannot tell which side changed a document, and
	// every update of a document the remote already has is a conflict.
	AmendMode bool
}

const maxConflictLabels = 5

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

// Unwrap lets errors.Is(err, ErrSyncConflict) match.
func (e *SyncConflictError) Unwrap() error {
	return ErrSyncConflict
}

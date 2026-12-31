package ledgerdbsdk

import (
	"errors"

	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// The sentinels a caller can match with errors.Is. Each method says which it
// returns and whether wrapped; their texts never change.
var (
	// ErrRepoPathRequired is returned, itself, by New and Open for a blank
	// Config.RepoPath.
	ErrRepoPathRequired = errors.New("ledgerdb-sdk: repo path required")
	// ErrIndexNotOpen is returned, itself, by the sidecar calls before
	// OpenIndex and after Close, and by one that was reading the sidecar
	// when Close closed it.
	ErrIndexNotOpen = errors.New("ledgerdb-sdk: index database is not open")
	// ErrWatchRunning is returned, itself, by StartIndexWatch while a watch
	// runs.
	ErrWatchRunning = errors.New("ledgerdb-sdk: index watch already running")
	// ErrNotFound is returned, itself, for a document that never existed,
	// by the document calls and GetIndexed. A deleted document is not "not
	// found" for the document calls (see Client.Get).
	ErrNotFound = errors.New("ledgerdb-sdk: document not found")
	// ErrManifestMismatch is returned, wrapped, by New when the configured
	// format contradicts the repository's (see Config.StreamLayout).
	ErrManifestMismatch = errors.New("ledgerdb-sdk: config does not match repository manifest")
	// ErrInvalidCursor is returned for a cursor that does not decode: itself
	// by LogPaginated, wrapped with the reason by QueryPaginated, which
	// also wraps it for a limit above the largest page it accepts.
	ErrInvalidCursor = errors.New("ledgerdb-sdk: invalid cursor")
	// ErrMissingOrderBy is returned, itself, by QueryPaginated for a query
	// without ORDER BY.
	ErrMissingOrderBy = errors.New("ledgerdb-sdk: paginated query must include ORDER BY")
	// ErrSyncConflict reports local and remote work that could not be
	// integrated automatically: documents changed on both sides, in Sync
	// and in the auto-sync of a write (see *SyncConflictError); in Push, a
	// push rejected because the remote is ahead; or, in Sync, histories it
	// cannot replay (local merge commits, or several merge bases with the
	// remote). Nothing local is lost. Documents changed on both sides are
	// resolved with Sync and a ConflictPolicy, and a rejected push with
	// Sync; no policy replays a history Sync cannot replay, which has to
	// be made linear with git first.
	ErrSyncConflict = errors.New("ledgerdb-sdk: sync conflict")
	// ErrRemoteChanged reports that the remote kept moving during a sync.
	// Retrying is safe.
	ErrRemoteChanged = errors.New("ledgerdb-sdk: remote changed during sync")
	// ErrInvalidConflictPolicy rejects an unknown ConflictPolicy.
	ErrInvalidConflictPolicy = errors.New("ledgerdb-sdk: invalid conflict policy")
	// ErrSchemaViolation reports a document rejected by its collection schema
	// (only collections applied with --enforce-schema validate writes).
	ErrSchemaViolation = docapp.ErrSchemaViolation
	// ErrInvalidJSON reports a payload or patch that is not valid JSON.
	ErrInvalidJSON = docapp.ErrInvalidJSON
	// ErrInvalidPatch reports a JSON Patch that is malformed or does not
	// apply to the current document (a missing path, a failed test).
	ErrInvalidPatch = docapp.ErrInvalidPatch
	// ErrHeadChanged reports a write that lost a race with another writer:
	// refs/heads/main moved on every attempt, or the document changed after
	// the write read it. Nothing was written, and retrying can succeed; when
	// another writer changed the same document, read it first if its changes
	// matter, because a new Put replaces them.
	ErrHeadChanged = domain.ErrHeadChanged
	// ErrFormatAmbiguous is returned by New and Open when db.yaml is missing
	// and the documents in the repository do not share one stream format, so
	// opening it with either layout would hide documents. Write db.yaml with
	// `ledgerdb repair manifest` (choosing the format) before opening it.
	ErrFormatAmbiguous = domain.ErrFormatAmbiguous
	// ErrFsckFailed is returned by Maintain when the connectivity check
	// reports problems; the result still carries the fsck output.
	ErrFsckFailed = errors.New("ledgerdb-sdk: git fsck reported problems")
)

// SyncConflictError lists the documents changed both locally and remotely.
// The local tip is preserved under Ref, so no local commit is lost.
//
// Invariants: mapSyncErr makes it, with the error of the sync as its cause;
// errors.Is matches ErrSyncConflict, and through the cause the conflict
// error of the domain. One a caller builds has no cause: it still matches
// ErrSyncConflict, and reads as it.
type SyncConflictError struct {
	Conflicts []SyncConflict
	// Ref is where the local commits from before the sync are kept.
	Ref string
	// LocalHead and RemoteHead are the two tips that diverged.
	LocalHead  string
	RemoteHead string
	cause      error
}

// Error returns the text of the cause, which lists the conflicts, prefixed
// with "ledgerdb-sdk: "; without a cause, the text of ErrSyncConflict.
func (e *SyncConflictError) Error() string {
	if e.cause == nil {
		return ErrSyncConflict.Error()
	}
	return "ledgerdb-sdk: " + e.cause.Error()
}

// Is makes errors.Is(err, ErrSyncConflict) match.
func (e *SyncConflictError) Is(target error) bool {
	return target == ErrSyncConflict
}

// Unwrap returns the error of the sync the conflict came from; nil without
// one.
func (e *SyncConflictError) Unwrap() error {
	return e.cause
}

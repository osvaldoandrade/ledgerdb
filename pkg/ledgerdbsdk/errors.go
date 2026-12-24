package ledgerdbsdk

import (
	"errors"

	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

var (
	ErrRepoPathRequired = errors.New("ledgerdb-sdk: repo path required")
	ErrIndexNotOpen     = errors.New("ledgerdb-sdk: index database is not open")
	ErrWatchRunning     = errors.New("ledgerdb-sdk: index watch already running")
	ErrNotFound         = errors.New("ledgerdb-sdk: document not found")
	ErrManifestMismatch = errors.New("ledgerdb-sdk: config does not match repository manifest")
	ErrInvalidCursor    = errors.New("ledgerdb-sdk: invalid cursor")
	ErrMissingOrderBy   = errors.New("ledgerdb-sdk: paginated query must include ORDER BY")
	// ErrSyncConflict reports local and remote work that could not be
	// integrated automatically: documents changed on both sides (see
	// *SyncConflictError) or a push rejected because the remote is ahead.
	// Nothing local is lost; resolve with Sync and a ConflictPolicy.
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
)

// SyncConflictError lists the documents changed both locally and remotely.
// The local tip is preserved under Ref, so no local commit is lost.
type SyncConflictError struct {
	Conflicts  []SyncConflict
	Ref        string
	LocalHead  string
	RemoteHead string
	cause      error
}

func (e *SyncConflictError) Error() string {
	return "ledgerdb-sdk: " + e.cause.Error()
}

// Is makes errors.Is(err, ErrSyncConflict) match.
func (e *SyncConflictError) Is(target error) bool {
	return target == ErrSyncConflict
}

func (e *SyncConflictError) Unwrap() error {
	return e.cause
}

package index

import "errors"

// Errors a caller can match with errors.Is. The CLI prints their texts and
// maps them to exit codes, and classifyErr turns the first six into the
// reason label of ledgerdb_sync_errors_total, so the texts never change. A
// sync returns each one itself or wrapped by the port that produced it, as
// its comment says; the service never wraps them further.
var (
	// ErrCommitNotFound: the commit the sidecar recorded is no longer in the
	// history of main (the history was rewritten, or the sidecar belongs to
	// another repository). The commit source returns it, wrapped or not; a
	// sync with SyncOptions.AllowReset rebuilds the sidecar instead, and so
	// does one with SyncOptions.ResetReplayed while the repository still
	// holds the commit.
	ErrCommitNotFound = errors.New("last indexed commit not found in repo")
	// ErrMergeCommitUnsupported: a history sync met a commit with more than
	// one parent, which it cannot replay. The commit source returns it.
	ErrMergeCommitUnsupported = errors.New("merge commits are not supported")
	// ErrFetchUnavailable: SyncOptions.Fetch was set on a service built
	// without a Fetcher.
	ErrFetchUnavailable = errors.New("fetch is not configured")
	// ErrMissingDocument: a patch, or a merge without a snapshot, for a
	// document the sidecar does not hold or holds as deleted.
	ErrMissingDocument = errors.New("document missing for patch")
	// ErrPatchUnsupported: a patch, or a merge without a snapshot, on a
	// service built without a Patcher.
	ErrPatchUnsupported = errors.New("patch operations not supported")
	// ErrStateUnavailable: the head of main has no state tree (a repository
	// written before state entries existed). The commit source returns it,
	// wrapped or not; a state sync then falls back to history.
	ErrStateUnavailable = errors.New("state tree not available")
	// ErrInvalidInterval, ErrInvalidJitter and ErrInvalidBatchCommits: an
	// option of `index sync` or `index watch` is out of range.
	// WatchLoop.Validate returns the first two and SyncOptions.Validate the
	// third, themselves, to a driver that checks what its user gave; Run and
	// Sync never return them: they read such a value as its default.
	ErrInvalidInterval     = errors.New("invalid sync interval")
	ErrInvalidJitter       = errors.New("invalid sync jitter")
	ErrInvalidBatchCommits = errors.New("invalid commit batch size")
	// ErrWatchGaveUp: a WatchLoop reached WatchLoop.ExitAfterErrors
	// consecutive failures. Run returns it wrapped together with the last
	// failure, so both match.
	ErrWatchGaveUp = errors.New("index watch gave up")
	// ErrStateChanged: the sidecar no longer records the state a transaction
	// of the sync was conditional on, so another sync committed in between.
	// StoreTx.SetState returns it, wrapped or not; the sync rolls the
	// transaction back and starts again from the state the sidecar then
	// records, and returns the error only when that happened syncAttempts
	// times in a row. classifyErr reports it as "other": it adds no value to
	// the reason label.
	ErrStateChanged = errors.New("index state changed by another sync")
)

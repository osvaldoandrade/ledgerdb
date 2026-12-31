package ledgerdbsdk

import (
	"context"
	"errors"
	"fmt"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// ConflictPolicy decides what Sync does with documents changed both locally
// and remotely since the histories diverged.
type ConflictPolicy string

// The conflict policies; any other value fails Sync with
// ErrInvalidConflictPolicy.
const (
	// ConflictFail stops with a *SyncConflictError and leaves local main
	// untouched (default).
	ConflictFail ConflictPolicy = "fail"
	// ConflictTheirs keeps the remote version of each conflicting document.
	ConflictTheirs ConflictPolicy = "theirs"
	// ConflictOurs writes the local version of each conflicting document on
	// top of the remote version.
	ConflictOurs ConflictPolicy = "ours"
)

// SyncOptions configures Client.Sync.
type SyncOptions struct {
	// OnConflict is applied to the documents changed on both sides; empty
	// means ConflictFail.
	OnConflict ConflictPolicy
	// MaxAttempts bounds the fetch→integrate→push cycles retried when the
	// remote moves during the sync (default 3).
	MaxAttempts int
}

// SyncConflict identifies a document changed on both sides.
type SyncConflict struct {
	Collection string
	DocID      string
	// Stream is the document's stream directory below documents/ and state/.
	Stream string
}

// SyncResult reports what Sync did.
type SyncResult struct {
	// Remote is false when the repository has no origin.
	Remote bool
	// Fetched reports that origin's main was fetched at least once.
	Fetched bool
	// LocalHeadBefore and LocalHead are local main when the sync started
	// and when it ended; RemoteHead is origin's main as last seen.
	LocalHeadBefore string
	LocalHead       string
	RemoteHead      string
	// FastForwarded reports that local main moved to origin's main without
	// rewriting anything.
	FastForwarded bool
	// Replayed counts local commits rewritten on top of the remote main.
	Replayed int
	// Pushed reports that local main was pushed.
	Pushed bool
	// Attempts counts the fetch→integrate→push cycles that ran.
	Attempts int
	// Resolution is the policy applied to Conflicts; empty without conflicts.
	Resolution ConflictPolicy
	Conflicts  []SyncConflict
	// ConflictsRef preserves the local commits from before the resolution.
	ConflictsRef string
}

// Sync fetches the remote main, integrates it without discarding any local
// commit (fast-forward, or replay of the local commits on top of the remote
// main) and pushes. Documents changed on both sides are handled according to
// opts.OnConflict; with the default policy Sync returns a *SyncConflictError
// (errors.Is(err, ErrSyncConflict)) and the local tip is preserved under the
// ref it names.
//
// Guarantees: the result reports what ran also when Sync fails.
// Errors: those of mapSyncErr: a *SyncConflictError; ErrSyncConflict,
// ErrRemoteChanged or ErrInvalidConflictPolicy, wrapped; the others of the
// sync (see remoteapp.Service.Sync). For a client made before its
// repository, those of the format (see Client.bind), with a zero result.
// Concurrency: safe from any goroutine and any process (see
// remoteapp.Service.Sync).
//
// Time: O(a·(t + r)) | Space: O(t + r), where a is the number of cycles, t
// the size of what one fetch and one push transfer and r the size of the
// local commits replayed.
func (c *Client) Sync(ctx context.Context, opts SyncOptions) (SyncResult, error) {
	f, err := c.format(ctx)
	if err != nil {
		return SyncResult{}, err
	}
	result, err := c.repo().RemoteService(f.historyMode).Sync(ctx, domain.SyncOptions{
		OnConflict:  domain.ConflictPolicy(opts.OnConflict),
		MaxAttempts: opts.MaxAttempts,
	})
	return toSDKSyncResult(result), mapSyncErr(err)
}

// toSDKSyncResult returns result in the form of the SDK.
//
// Time: O(n) | Space: O(n), where n is the number of conflicts.
func toSDKSyncResult(result domain.SyncResult) SyncResult {
	return SyncResult{
		Remote:          result.Remote,
		Fetched:         result.Fetched,
		LocalHeadBefore: result.LocalHeadBefore,
		LocalHead:       result.LocalHead,
		RemoteHead:      result.RemoteHead,
		FastForwarded:   result.FastForwarded,
		Replayed:        result.Replayed,
		Pushed:          result.Pushed,
		Attempts:        result.Attempts,
		Resolution:      ConflictPolicy(result.Resolution),
		Conflicts:       toSDKSyncConflicts(result.Conflicts),
		ConflictsRef:    result.ConflictsRef,
	}
}

// toSDKSyncConflicts returns conflicts in the form of the SDK, nil when
// there are none.
//
// Time: O(n) | Space: O(n), where n is len(conflicts).
func toSDKSyncConflicts(conflicts []domain.SyncConflict) []SyncConflict {
	if len(conflicts) == 0 {
		return nil
	}
	out := make([]SyncConflict, len(conflicts))
	for i, c := range conflicts {
		out[i] = SyncConflict(c)
	}
	return out
}

// syncErrors are the sync errors of the domain the SDK wraps in its own
// sentinels, tested in order. Read-only.
var syncErrors = [...]struct{ domain, sdk error }{
	{domain.ErrSyncConflict, ErrSyncConflict},
	{domain.ErrRemoteChanged, ErrRemoteChanged},
	{domain.ErrInvalidConflictPolicy, ErrInvalidConflictPolicy},
}

// mapSyncErr converts sync errors into exported SDK errors: a conflict of
// documents becomes a *SyncConflictError, an error that matches one of
// syncErrors is wrapped as "<sdk sentinel>: <err>", so that both sentinels
// match, and any other error, nil included, passes as it is.
//
// Concurrency: pure; safe from any goroutine.
// Why the early return: errors.As needs its target on the heap, and Sync
// maps the nil of every sync that succeeds.
//
// Time: O(s·k + n) | Space: O(n), where s is len(syncErrors), k the depth of
// the chain of wrapped errors and n the number of conflicts.
func mapSyncErr(err error) error {
	if err == nil {
		return nil
	}
	var conflict *domain.SyncConflictError
	if errors.As(err, &conflict) {
		return &SyncConflictError{
			Conflicts:  toSDKSyncConflicts(conflict.Conflicts),
			Ref:        conflict.Ref,
			LocalHead:  conflict.LocalHead,
			RemoteHead: conflict.RemoteHead,
			cause:      err,
		}
	}
	for _, m := range syncErrors {
		if errors.Is(err, m.domain) {
			return fmt.Errorf("%w: %w", m.sdk, err)
		}
	}
	return err
}

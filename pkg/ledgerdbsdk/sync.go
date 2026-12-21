package ledgerdbsdk

import (
	"context"
	"errors"
	"fmt"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
)

// ConflictPolicy decides what Sync does with documents changed both locally
// and remotely since the histories diverged.
type ConflictPolicy string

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
	Remote          bool
	Fetched         bool
	LocalHeadBefore string
	LocalHead       string
	RemoteHead      string
	FastForwarded   bool
	// Replayed counts local commits rewritten on top of the remote main.
	Replayed int
	Pushed   bool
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
func (c *Client) Sync(ctx context.Context, opts SyncOptions) (SyncResult, error) {
	result, err := c.store.Sync(ctx, c.cfg.RepoPath, gitrepo.SyncOptions{
		OnConflict:  gitrepo.ConflictPolicy(opts.OnConflict),
		MaxAttempts: opts.MaxAttempts,
	})
	return toSDKSyncResult(result), mapSyncErr(err)
}

func toSDKSyncResult(result gitrepo.SyncResult) SyncResult {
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

func toSDKSyncConflicts(conflicts []domain.SyncConflict) []SyncConflict {
	if len(conflicts) == 0 {
		return nil
	}
	out := make([]SyncConflict, 0, len(conflicts))
	for _, c := range conflicts {
		out = append(out, SyncConflict{Collection: c.Collection, DocID: c.DocID, Stream: c.Stream})
	}
	return out
}

// mapSyncErr converts sync errors into exported SDK errors.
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
	switch {
	case errors.Is(err, domain.ErrSyncConflict):
		return fmt.Errorf("%w: %w", ErrSyncConflict, err)
	case errors.Is(err, domain.ErrRemoteChanged):
		return fmt.Errorf("%w: %w", ErrRemoteChanged, err)
	case errors.Is(err, domain.ErrInvalidConflictPolicy):
		return fmt.Errorf("%w: %w", ErrInvalidConflictPolicy, err)
	}
	return err
}

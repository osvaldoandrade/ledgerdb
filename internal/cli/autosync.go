package cli

import (
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/spf13/cobra"
)

// runWithAutoSync runs fn, a write to the repository of opts, in step with
// origin: a fetch first, which only fast-forwards and never discards a local
// commit, then the write, then a sync that replays the write on top of
// anything pushed in the meantime and publishes it. With --sync=false
// (LEDGERDB_AUTO_SYNC=false) only the write runs.
//
// Guarantees: the write runs only after a successful fetch; a sync conflict
// leaves the write committed locally and preserved under
// refs/ledgerdb/conflicts/.
// Errors: the first error of the fetch, of fn or of the sync, as it is; the
// remote's sentinels (domain.ErrSyncConflict, domain.ErrRemoteChanged, ...)
// match, and NormalizeError classifies them.
// Concurrency: see RootOptions.
// Why the sync pushes first: the write is based on a fresh fetch, so a plain
// fast-forward push publishes it unless origin moved in between, and only
// then does the sync fetch and replay.
//
// Time: O(1) | Space: O(1), plus fn and the exchanges with origin.
func runWithAutoSync(cmd *cobra.Command, opts *RootOptions, fn func() error) error {
	if !opts.AutoSync {
		return fn()
	}
	err := spin(cmd, opts.JSONOutput, renderer.dim, "Fetching origin", func() error {
		return opts.deps.Remote.Fetch(cmd.Context(), opts.Config, opts.RepoPath)
	})
	if err != nil {
		return err
	}
	if err := fn(); err != nil {
		return err
	}
	return spin(cmd, opts.JSONOutput, renderer.dim, "Syncing origin", func() error {
		_, err := opts.deps.Remote.Sync(cmd.Context(), opts.Config, opts.RepoPath, domain.SyncOptions{PushFirst: true})
		return err
	})
}

// autoPush pushes local main to origin as a fast-forward: what `ledgerdb
// push` does.
//
// Errors: the push's, as it is; domain.ErrSyncConflict when origin's main has
// moved.
// Concurrency: see RootOptions.
//
// Time: O(1) | Space: O(1), plus the push.
func autoPush(cmd *cobra.Command, opts *RootOptions) error {
	return spin(cmd, opts.JSONOutput, renderer.dim, "Pushing origin", func() error {
		return opts.deps.Remote.Push(cmd.Context(), opts.Config, opts.RepoPath)
	})
}

package cli

import (
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/spf13/cobra"
)

// runWithAutoSync keeps a write in step with origin: a fetch first (it only
// fast-forwards, local commits are never discarded), then the write, then a
// sync that replays the write on top of anything pushed in the meantime and
// publishes it. With --sync=false (LEDGERDB_AUTO_SYNC=false) only the write
// runs.
//
// Guarantees: the write runs only after a successful fetch; a sync conflict
// leaves the write committed locally and preserved under
// refs/ledgerdb/conflicts/.
// Errors: the first error of the fetch, of fn or of the sync, as it is.
// Concurrency: see RootOptions.
func runWithAutoSync(cmd *cobra.Command, opts *RootOptions, fn func() error) error {
	if !opts.AutoSync {
		return fn()
	}
	if err := autoFetch(cmd, opts); err != nil {
		return err
	}
	if err := fn(); err != nil {
		return err
	}
	return autoSync(cmd, opts)
}

// autoFetch fetches origin's main before a write, behind a spinner on a
// terminal.
//
// Errors: the fetch's.
func autoFetch(cmd *cobra.Command, opts *RootOptions) error {
	spin := spinnerEnabled(cmd.ErrOrStderr(), opts.JSONOutput)
	label := newRenderer(cmd.ErrOrStderr(), opts.JSONOutput).dim("Fetching origin")
	return withSpinner(cmd.Context(), cmd.ErrOrStderr(), spin, label, func() error {
		return opts.deps.Remote.Fetch(cmd.Context(), opts.Config, opts.RepoPath)
	})
}

// autoSync publishes a write, behind a spinner on a terminal. The write was
// based on a fresh fetch, so it starts with a plain fast-forward push and only
// fetches and replays when origin moved in between.
//
// Errors: the sync's.
func autoSync(cmd *cobra.Command, opts *RootOptions) error {
	spin := spinnerEnabled(cmd.ErrOrStderr(), opts.JSONOutput)
	label := newRenderer(cmd.ErrOrStderr(), opts.JSONOutput).dim("Syncing origin")
	return withSpinner(cmd.Context(), cmd.ErrOrStderr(), spin, label, func() error {
		_, err := opts.deps.Remote.Sync(cmd.Context(), opts.Config, opts.RepoPath, domain.SyncOptions{PushFirst: true})
		return err
	})
}

// autoPush pushes local main to origin as a fast-forward, behind a spinner on
// a terminal: what `ledgerdb push` does.
//
// Errors: the push's; a conflict when origin's main has moved.
func autoPush(cmd *cobra.Command, opts *RootOptions) error {
	spin := spinnerEnabled(cmd.ErrOrStderr(), opts.JSONOutput)
	label := newRenderer(cmd.ErrOrStderr(), opts.JSONOutput).dim("Pushing origin")
	return withSpinner(cmd.Context(), cmd.ErrOrStderr(), spin, label, func() error {
		return opts.deps.Remote.Push(cmd.Context(), opts.Config, opts.RepoPath)
	})
}

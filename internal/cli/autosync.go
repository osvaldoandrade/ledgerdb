package cli

import (
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/spf13/cobra"
)

// runWithAutoSync keeps a write in step with origin: a fetch first (it only
// fast-forwards, local commits are never discarded), then the write, then a
// sync that replays the write on top of anything pushed in the meantime and
// publishes it. A sync conflict leaves the write committed locally and
// preserved under refs/ledgerdb/conflicts/.
func runWithAutoSync(cmd *cobra.Command, opts *RootOptions, store *gitrepo.Store, fn func() error) error {
	if !opts.AutoSync {
		return fn()
	}
	if err := autoFetch(cmd, opts, store); err != nil {
		return err
	}
	if err := fn(); err != nil {
		return err
	}
	return autoSync(cmd, opts, store)
}

func autoFetch(cmd *cobra.Command, opts *RootOptions, store *gitrepo.Store) error {
	spin := spinnerEnabled(cmd.ErrOrStderr(), opts.JSONOutput)
	label := newRenderer(cmd.ErrOrStderr(), opts.JSONOutput).dim("Fetching origin")
	return withSpinner(cmd.Context(), cmd.ErrOrStderr(), spin, label, func() error {
		return store.Fetch(cmd.Context(), opts.RepoPath)
	})
}

// autoSync publishes a write. The write was based on a fresh fetch, so it
// starts with a plain fast-forward push and only fetches and replays when
// origin moved in between.
func autoSync(cmd *cobra.Command, opts *RootOptions, store *gitrepo.Store) error {
	spin := spinnerEnabled(cmd.ErrOrStderr(), opts.JSONOutput)
	label := newRenderer(cmd.ErrOrStderr(), opts.JSONOutput).dim("Syncing origin")
	return withSpinner(cmd.Context(), cmd.ErrOrStderr(), spin, label, func() error {
		_, err := store.Sync(cmd.Context(), opts.RepoPath, domain.SyncOptions{PushFirst: true})
		return err
	})
}

func autoPush(cmd *cobra.Command, opts *RootOptions, store *gitrepo.Store) error {
	spin := spinnerEnabled(cmd.ErrOrStderr(), opts.JSONOutput)
	label := newRenderer(cmd.ErrOrStderr(), opts.JSONOutput).dim("Pushing origin")
	return withSpinner(cmd.Context(), cmd.ErrOrStderr(), spin, label, func() error {
		return store.Push(cmd.Context(), opts.RepoPath)
	})
}

package cli

import (
	"context"
	"errors"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	remoteapp "github.com/osvaldoandrade/ledgerdb/internal/app/remote"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/spf13/cobra"
)

// RemoteService is what sync, push and the automatic sync around every
// write call: remoteapp.Service.
type RemoteService interface {
	// Sync integrates origin's main and pushes local commits without
	// discarding any (see `ledgerdb sync --help`).
	Sync(ctx context.Context, opts domain.SyncOptions) (domain.SyncResult, error)
	// Push pushes local main to origin as a fast-forward; a rejected push
	// returns domain.ErrSyncConflict.
	Push(ctx context.Context) error
	// WriteThenSync runs write between a fetch of origin and a sync that
	// publishes it, each exchange with origin inside progress. Once write
	// succeeded its result comes back, and a sync that failed after it is
	// reported as a *remoteapp.UnpublishedError. A write that failed is not
	// synced, and only one that is committed all the same
	// (domain.ErrDurabilityUnknown) keeps its result.
	WriteThenSync(ctx context.Context, write func() (chain.PutResult, error), progress remoteapp.Progress) (chain.PutResult, error)
}

// runWithAutoSync runs fn, a write to the repository of opts that is not
// one transaction (a collection applied, migrations, snapshots, each of
// which may be run again without repeating anything), in step with origin
// (writeThenSync). With --sync=false (LEDGERDB_AUTO_SYNC=false) only the
// write runs.
//
// Errors: the first error of the fetch, of fn or of the sync, as it is; the
// remote's sentinels (domain.ErrSyncConflict, domain.ErrRemoteChanged, ...)
// match, and NormalizeError classifies them.
// Concurrency: see RootOptions.
//
// Time: O(1) | Space: O(1), plus fn and the exchanges with origin.
func runWithAutoSync(cmd *cobra.Command, opts *RootOptions, fn func() error) error {
	if !opts.AutoSync {
		return fn()
	}
	return writeThenSync(cmd, opts, func() (chain.PutResult, error) { return chain.PutResult{}, fn() })
}

// runDocWrite runs write, the write of one document, in step with origin
// (writeThenSync), and prints its result (writePutResult) once it is
// committed, before the sync. With --sync=false only the write runs.
//
// Guarantees: a write whose result could not be printed is not synced, as
// a write that failed is not. A write that is committed while its last
// flush failed (domain.ErrDurabilityUnknown) has its result printed like
// any committed write, and is not synced.
// Errors: write's, the one of a write committed with unknown durability as
// a *committedError, which carries its commit and its transaction id; the
// writer's; those of writeThenSync, whose error of a failed sync carries
// the commit and the transaction id of the write.
// Concurrency: see RootOptions.
// Why the result is handed over, not printed by the command: the rule of
// the sync after a write must know what was committed to say so when the
// sync fails.
//
// Time: O(1) | Space: O(1), plus write and the exchanges with origin.
func runDocWrite(cmd *cobra.Command, opts *RootOptions, write func() (chain.PutResult, error)) error {
	return writeThenSync(cmd, opts, func() (chain.PutResult, error) {
		result, err := write()
		if err != nil && !errors.Is(err, domain.ErrDurabilityUnknown) {
			return chain.PutResult{}, err
		}
		printed := writePutResult(cmd, result, opts.JSONOutput)
		if err != nil {
			return result, &committedError{result: result, err: err}
		}
		return result, printed
	})
}

// committedError is the error of a write of one document that is committed
// although it reports a failure: its last flush to the device failed
// (domain.ErrDurabilityUnknown). It keeps what the write committed beside
// the error, for the details of the error the CLI reports
// (committedDetails), where a caller that must not run the write again
// finds the commit.
//
// Invariants: err is not nil and matches domain.ErrDurabilityUnknown; the
// error reads as err does, and errors.Is and errors.As see through to it.
// Concurrency: read-only once returned; safe to read from any goroutine.
type committedError struct {
	result chain.PutResult
	err    error
}

// Error returns the text of the error of the write, unchanged.
func (e *committedError) Error() string { return e.err.Error() }

// Unwrap returns the error of the write.
func (e *committedError) Unwrap() error { return e.err }

// writeThenSync runs write in step with origin, by the one rule of the
// writes that publish themselves (remoteapp.Service.WriteThenSync): a fetch
// first, which only fast-forwards and never discards a local commit, then
// the write, then a sync that replays the write on top of anything pushed
// in the meantime and publishes it. The fetch and the sync run behind the
// spinners "Fetching origin" and "Syncing origin". With --sync=false only
// the write runs.
//
// Guarantees: the write runs only after a successful fetch; a sync conflict
// leaves the write committed locally and preserved under
// refs/ledgerdb/conflicts/. No sync follows a write that returned an error.
// Errors: the first error of the fetch or of write, as it is; the sync's,
// for a write that handed over the result of its commit, as a
// *remoteapp.UnpublishedError, which reads and matches as the sync's error
// does (domain.ErrSyncConflict, domain.ErrRemoteChanged, ...), so
// NormalizeError gives it the exit code and the kind of that error, never
// retryable: the write is committed, and running the command again would
// apply it twice. For a write that handed over nothing the error of the
// sync comes as it is.
// Concurrency: see RootOptions.
//
// Time: O(1) | Space: O(1), plus write and the exchanges with origin.
func writeThenSync(cmd *cobra.Command, opts *RootOptions, write func() (chain.PutResult, error)) error {
	if !opts.AutoSync {
		_, err := write()
		return err
	}
	labels := [...]string{remoteapp.StageFetch: "Fetching origin", remoteapp.StageSync: "Syncing origin"}
	_, err := opts.deps.Remote.RemoteService(opts.Config).WriteThenSync(cmd.Context(), write, func(stage remoteapp.Stage, step func() error) error {
		return spin(cmd, opts.JSONOutput, renderer.dim, labels[stage], step)
	})
	return err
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
		return opts.deps.Remote.RemoteService(opts.Config).Push(cmd.Context())
	})
}

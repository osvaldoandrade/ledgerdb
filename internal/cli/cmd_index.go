package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/spf13/cobra"
)

// newIndexCmd builds `index`, the group of the commands on the SQLite
// sidecar.
func newIndexCmd(*RootOptions) *cobra.Command {
	return groupCmd("index", "External index operations")
}

// indexSyncFlags are the flags `index sync` and `index watch` share: where
// the sidecar is and how one sync runs.
//
// Invariants: register gives every field its default before the flags are
// parsed.
// Concurrency: written by the flag parser, then read by the command, both
// on the goroutine of the invocation (see RootOptions).
type indexSyncFlags struct {
	dbPath       string
	fetch        bool
	batchCommits int
	batchDocs    int
	fast         bool
	mode         string
	autoRebuild  bool
}

// register adds the shared flags to cmd, --db required.
//
// Concurrency: called while the command is built, by its builder alone.
func (f *indexSyncFlags) register(cmd *cobra.Command) {
	flags := cmd.Flags()
	flags.StringVar(&f.dbPath, "db", "", "Path to SQLite index database")
	flags.BoolVar(&f.fetch, "fetch", true, "Fetch remote updates before syncing")
	flags.IntVar(&f.batchCommits, "batch-commits", 1, "Commits per SQLite transaction (>=1, history mode)")
	flags.IntVar(&f.batchDocs, "batch-docs", indexapp.DefaultStateBatchSize, "Documents per SQLite transaction (>=1, state mode)")
	flags.BoolVar(&f.fast, "fast", false, "Relax SQLite durability for faster indexing")
	flags.StringVar(&f.mode, "mode", string(indexapp.ModeState), "Index source (history, state)")
	flags.BoolVar(&f.autoRebuild, "auto-rebuild", false, "Reset and rebuild the index when its last indexed commit no longer exists (amend mode always does)")
	// It fails only for a flag that does not exist.
	_ = cmd.MarkFlagRequired("db")
}

// syncOptions checks the flags and returns the options of a sync of the
// repository of opts, which may rebuild the sidecar in amend mode
// (indexapp.ResetAllowed) or with --auto-rebuild.
//
// Errors, in this order: indexapp.SyncOptions.Validate's,
// indexapp.ErrInvalidBatchCommits for --batch-commits below 1, exit 1 as
// the characterization pins; a validation error for --batch-docs below 1,
// which the use case would read as its default; a usage error wrapping
// indexapp.ParseMode's for a --mode that does not exist; both exit 2.
// Concurrency: see RootOptions.
// Why the mode is parsed last: the errors keep the order they always had.
func (f *indexSyncFlags) syncOptions(opts *RootOptions) (indexapp.SyncOptions, error) {
	syncOpts := indexapp.SyncOptions{
		Fetch: f.fetch,
		// Amend mode rewrites history, so a vanished checkpoint is expected
		// there; in append mode it signals a rewrite and needs --auto-rebuild.
		AllowReset:     indexapp.ResetAllowed(opts.HistoryMode) || f.autoRebuild,
		BatchCommits:   f.batchCommits,
		StateBatchSize: f.batchDocs,
	}
	if err := syncOpts.Validate(); err != nil {
		return indexapp.SyncOptions{}, err
	}
	if f.batchDocs <= 0 {
		return indexapp.SyncOptions{}, validationError(errors.New("--batch-docs must be >= 1"))
	}
	mode, err := indexapp.ParseMode(f.mode)
	if err != nil {
		return indexapp.SyncOptions{}, usageError{err: err}
	}
	syncOpts.Mode = mode
	return syncOpts, nil
}

// IndexSyncer is what `index sync` and `index watch` call on their use
// case, which is bound to the repository of the invocation and to the
// sidecar the command opened. indexapp.SyncService implements it.
type IndexSyncer interface {
	// Sync brings the sidecar up to date with main once, as opts says, and
	// returns what it applied, also when it fails part of the way.
	Sync(ctx context.Context, opts indexapp.SyncOptions) (indexapp.SyncResult, error)
}

// newIndexSyncCmd builds `index sync`, which brings the sidecar of --db up
// to date with main once (indexapp.SyncService.Sync) behind the spinner and
// prints what it applied (writeIndexSyncResult).
//
// Errors: those of syncOptions; those of opening the sidecar; those of the
// sync: indexapp.ErrCommitNotFound when the last indexed commit vanished
// without a reset allowed, indexapp.ErrMissingDocument, exit 4;
// indexapp.ErrMergeCommitUnsupported and ErrPatchUnsupported, exit 2; the
// fetch's and the sidecar's, exit 1.
// Concurrency: see RootOptions; the sidecar is closed when the command ends.
//
// Time: O(1) | Space: O(1) for the command, plus the sync.
func newIndexSyncCmd(opts *RootOptions) *cobra.Command {
	var f indexSyncFlags
	cmd := &cobra.Command{
		Use:   "sync",
		Short: "Sync the SQLite index from the ledger",
		Long: `Bring the SQLite sidecar at --db up to date with main, once. The sidecar is
a projection that can be rebuilt at any time: LedgerDB itself never reads
it.

  --mode state    one row per document with its current version, read from
                  the state/ tree; each sync applies only the documents that
                  changed since the previous one (default)
  --mode history  every transaction, replayed commit by commit

With --fetch (the default), origin's main is fetched first, and local main
moves to it only when that discards nothing. The last indexed commit is
recorded in the sidecar (ledger_index_state), so the next sync starts there.
When that commit no longer exists, the sidecar is rebuilt in amend mode or
with --auto-rebuild; otherwise the sync fails (exit 4).`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			syncOpts, err := f.syncOptions(opts)
			if err != nil {
				return err
			}
			build, sidecar, err := opts.deps.Index.IndexSync(cmd.Context(), opts.Config, f.dbPath, f.fast)
			if err != nil {
				return err
			}
			defer func() {
				_ = sidecar.Close()
			}()
			service := build(nil)
			var result indexapp.SyncResult
			err = spin(cmd, opts.JSONOutput, renderer.accent, "Syncing index", func() (err error) {
				result, err = service.Sync(cmd.Context(), syncOpts)
				return err
			})
			if err != nil {
				return err
			}
			return writeIndexSyncResult(cmd, result, opts.JSONOutput)
		},
	}
	f.register(cmd)
	return cmd
}

// indexWatchFlags are the flags of `index watch`: those of one sync, the
// schedule of the syncs and how failures end it, and where its telemetry
// goes.
//
// Concurrency: as indexSyncFlags; the loop's callbacks only read it.
type indexWatchFlags struct {
	indexSyncFlags
	interval, jitter, auditFlush            time.Duration
	onlyChanges, once, quiet, metricsPublic bool
	exitAfterErrors                         int
	metricsAddr, auditLog                   string
}

// newIndexWatchCmd builds `index watch`, which syncs the sidecar of --db
// again and again (indexapp.WatchLoop) until SIGINT or SIGTERM, optionally
// serving Prometheus metrics and writing an audit log of every sync.
//
// Guarantees: a failed sync is reported on stderr (writeWatchFailure), even
// with --quiet, and retried with backoff; the observers exist before the
// first sync and are stopped, then the sidecar closed, when the command
// ends.
// Errors: indexapp.WatchLoop.Validate's (indexapp.ErrInvalidInterval
// without --once and with an interval that is not positive,
// indexapp.ErrInvalidJitter for a negative jitter), then a validation error
// for a negative --exit-after-errors, all exit 2, before the repository is
// touched; those of syncOptions and of opening the sidecar; those of
// starting the metrics server (a non-loopback address without
// --metrics-allow-public exits 1, as the characterization pins) and of
// opening the audit log; the loop's (the last sync error once
// --exit-after-errors is reached). A signal ends the command with no error,
// also when it arrives while the sidecar opens.
// Concurrency: see RootOptions; the metrics server and the audit flusher run
// on goroutines of the telemetry adapter, owned by the context of the
// command and stopped by the deferred calls.
//
// Time: O(n) | Space: O(1) for the command, where n is the number of syncs
// it runs, plus each sync.
func newIndexWatchCmd(opts *RootOptions) *cobra.Command {
	var f indexWatchFlags
	cmd := &cobra.Command{
		Use:   "watch",
		Short: "Continuously sync the SQLite index",
		Long: `Continuously sync the SQLite index.

A failed sync does not stop the watcher: the error is reported on stderr (also
with --quiet) and in the metrics, and the sync is retried with exponential
backoff starting at --interval and capped at one minute. Use
--exit-after-errors to let a supervisor restart a watcher that keeps failing.
SIGINT/SIGTERM stop the watcher cleanly with exit code 0.`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			loop := &indexapp.WatchLoop{
				Interval:        f.interval,
				Jitter:          f.jitter,
				Once:            f.once,
				ExitAfterErrors: f.exitAfterErrors,
			}
			if err := loop.Validate(); err != nil {
				return err
			}
			if f.exitAfterErrors < 0 {
				return validationError(errors.New("--exit-after-errors must be >= 0"))
			}
			syncOpts, err := f.syncOptions(opts)
			if err != nil {
				return err
			}

			// A supervisor stops the watcher with SIGTERM: cancel the context
			// so the current transaction finishes or rolls back, the audit
			// log is flushed and the database is closed cleanly.
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()

			build, sidecar, err := opts.deps.Index.IndexSync(ctx, opts.Config, f.dbPath, f.fast)
			if err != nil {
				if ctx.Err() != nil {
					// The signal came while the sidecar opened: the watch
					// ends as it does when one interrupts a sync.
					return nil
				}
				return err
			}
			defer func() {
				_ = sidecar.Close()
			}()

			// The observers are added only once they exist: the Deps never
			// hand back a typed nil, which an Observer interface would hold
			// as a non-nil value that crashes on the first callback.
			stderr := cmd.ErrOrStderr()
			var observers []indexapp.Observer
			if strings.TrimSpace(f.metricsAddr) != "" {
				metrics, addr, stopMetrics, err := opts.deps.Index.ServeMetrics(ctx, f.metricsAddr, f.metricsPublic, func(err error) {
					_, _ = fmt.Fprintf(stderr, "metrics server error: %v\n", err)
				})
				if err != nil {
					return err
				}
				defer func() {
					_ = stopMetrics()
				}()
				if !f.quiet {
					_, _ = fmt.Fprintf(stderr, "metrics: serving /metrics on %s\n", addr)
				}
				observers = append(observers, metrics)
			}
			if strings.TrimSpace(f.auditLog) != "" {
				audit, auditLog, err := opts.deps.Index.OpenAuditLog(ctx, f.auditLog, cmd.OutOrStdout(), f.auditFlush)
				if err != nil {
					return err
				}
				defer func() {
					_ = auditLog.Close()
				}()
				observers = append(observers, audit)
			}
			service := build(indexapp.NewCombinedObserver(observers...))

			spinning := spinnerEnabled(stderr, opts.JSONOutput) && !f.quiet
			label := newRenderer(stderr, opts.JSONOutput).accent("Syncing index")
			loop.Sync = func(ctx context.Context) (indexapp.SyncResult, error) {
				var result indexapp.SyncResult
				err := withSpinner(stderr, spinning, label, func() (err error) {
					result, err = service.Sync(ctx, syncOpts)
					return err
				})
				return result, err
			}
			loop.OnResult = func(result indexapp.SyncResult) error {
				if f.quiet || (f.onlyChanges && !result.Changed()) {
					return nil
				}
				return writeIndexSyncResult(cmd, result, opts.JSONOutput)
			}
			loop.OnError = func(failure indexapp.WatchFailure) {
				writeWatchFailure(stderr, failure, opts.JSONOutput)
			}
			return loop.Run(ctx)
		},
	}
	f.register(cmd)
	flags := cmd.Flags()
	flags.DurationVar(&f.interval, "interval", 5*time.Second, "Polling interval for sync")
	flags.BoolVar(&f.onlyChanges, "only-changes", false, "Only emit output when new data is applied")
	flags.BoolVar(&f.once, "once", false, "Run a single sync and exit")
	flags.DurationVar(&f.jitter, "jitter", 0, "Add random jitter to the polling interval")
	flags.BoolVar(&f.quiet, "quiet", false, "Suppress output (errors are still reported)")
	flags.IntVar(&f.exitAfterErrors, "exit-after-errors", 0, "Exit after N consecutive sync errors (0 keeps retrying with backoff)")
	flags.StringVar(&f.metricsAddr, "metrics-addr", "", "Bind Prometheus /metrics on host:port (use 'auto' for 127.0.0.1:9090). Empty disables metrics.")
	flags.BoolVar(&f.metricsPublic, "metrics-allow-public", false, "Allow binding the metrics endpoint to a non-loopback host (off by default).")
	flags.StringVar(&f.auditLog, "audit-log", "", "Append JSON Lines audit records to the given path ('-' for stdout). Empty disables the audit log.")
	flags.DurationVar(&f.auditFlush, "audit-flush-interval", time.Second, "Interval between buffered audit-log flushes.")
	return cmd
}

// indexSyncOutput is the JSON of one index sync: whether the sidecar was
// rebuilt or fetched first, what was applied, and the commit it now
// corresponds to.
type indexSyncOutput struct {
	Reset            bool   `json:"reset"`
	Fetched          bool   `json:"fetched"`
	Commits          int    `json:"commits"`
	TxsApplied       int    `json:"txs_applied"`
	DocsUpserted     int    `json:"docs_upserted"`
	DocsDeleted      int    `json:"docs_deleted"`
	Collections      int    `json:"collections"`
	LastCommit       string `json:"last_commit,omitempty"`
	UniqueViolations int    `json:"unique_violations,omitempty"`
}

// writeIndexSyncResult prints the outcome of one sync on the stdout of cmd:
// indexSyncOutput with asJSON, else one "key: value" line per count, Status
// "applied" when commits or transactions were applied and "idle" otherwise,
// Reset and Unique Violations only when they happened.
//
// Errors: the writer's.
// Concurrency: see RootOptions; index watch calls it from the goroutine of
// its loop, one sync at a time.
//
// Time: O(1) | Space: O(1).
func writeIndexSyncResult(cmd *cobra.Command, result indexapp.SyncResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		return writeJSON(out, indexSyncOutput{
			Reset:            result.Reset,
			Fetched:          result.Fetched,
			Commits:          result.Commits,
			TxsApplied:       result.TxsApplied,
			DocsUpserted:     result.DocsUpserted,
			DocsDeleted:      result.DocsDeleted,
			Collections:      result.Collections,
			LastCommit:       result.LastCommit,
			UniqueViolations: result.UniqueViolations,
		})
	}

	ui := newRenderer(out, false)
	state := ui.dim("idle")
	if result.TxsApplied > 0 || result.Commits > 0 {
		state = ui.ok("applied")
	}
	rows := make([][2]string, 0, 10)
	rows = append(rows, [2]string{"Status", state})
	if result.Reset {
		rows = append(rows, [2]string{"Reset", ui.warn("true")})
	}
	rows = append(rows,
		[2]string{"Fetched", strconv.FormatBool(result.Fetched)},
		[2]string{"Commits", strconv.Itoa(result.Commits)},
		[2]string{"Txs Applied", strconv.Itoa(result.TxsApplied)},
		[2]string{"Docs Upserted", strconv.Itoa(result.DocsUpserted)},
		[2]string{"Docs Deleted", strconv.Itoa(result.DocsDeleted)},
		[2]string{"Collections", strconv.Itoa(result.Collections)},
	)
	if result.UniqueViolations > 0 {
		rows = append(rows, [2]string{"Unique Violations", ui.warn(fmt.Sprintf("%d (see table ledger_index_violations)", result.UniqueViolations))})
	}
	last := result.LastCommit
	if last == "" {
		last = ui.dim("(none)")
	}
	return writeRows(out, ui, append(rows, [2]string{"Last Commit", last}))
}

// writeWatchFailure reports a failed sync of index watch on w, whatever
// --quiet says: with asJSON one JSON Lines event, unindented, with the kind
// the error would exit with, else a warning line with the count of
// consecutive errors and the delay before the retry.
//
// Errors: none; a write that fails is dropped, as the next sync retries.
// Concurrency: called from the goroutine of the watch loop, one failure at a
// time.
//
// Time: O(m) | Space: O(m), where m is the length of the error message.
func writeWatchFailure(w io.Writer, failure indexapp.WatchFailure, asJSON bool) {
	if asJSON {
		_ = json.NewEncoder(w).Encode(struct {
			Event             string `json:"event"`
			Kind              string `json:"kind"`
			Message           string `json:"message"`
			ConsecutiveErrors int    `json:"consecutive_errors"`
			RetryInMillis     int64  `json:"retry_in_ms"`
		}{
			Event:             "index_sync_error",
			Kind:              string(NormalizeError(failure.Err).Kind),
			Message:           failure.Err.Error(),
			ConsecutiveErrors: failure.ConsecutiveErrors,
			RetryInMillis:     failure.RetryIn.Milliseconds(),
		})
		return
	}
	ui := newRenderer(w, false)
	_, _ = fmt.Fprintf(w, "%s: %v (consecutive errors: %d, retrying in %s)\n",
		ui.warn("index sync failed"), failure.Err, failure.ConsecutiveErrors, failure.RetryIn.Round(time.Millisecond))
}

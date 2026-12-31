package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/spf13/cobra"
)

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

// register adds the shared flags to cmd, --db required (requireFlags marks
// its absence as a usage error).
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
	cmd.PreRunE = requireFlags
}

// syncOptions checks the flags and returns the options of a sync of the
// repository of opts, which may rebuild the sidecar in amend mode
// (indexapp.ResetAllowed) or with --auto-rebuild.
//
// Errors, in this order: indexapp.SyncOptions.Validate's,
// indexapp.ErrInvalidBatchCommits for --batch-commits below 1, which is no
// validation error (see errorClasses); a validation error for --batch-docs
// below 1, which the use case would read as its default; a validation error
// with indexapp.ParseMode's for a --mode that does not exist; both exit 2.
// Concurrency: see RootOptions.
// Why the mode is parsed last: the order in which the mistakes of the flags
// are reported is pinned behaviour of the command.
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
		return indexapp.SyncOptions{}, validationError(err)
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
// without a reset allowed, indexapp.ErrMissingDocument,
// indexapp.ErrMergeCommitUnsupported and ErrPatchUnsupported; the fetch's
// and the sidecar's; the error of closing the sidecar, by itself after a
// sync that succeeded (nothing is printed then) and joined to the error of
// a sync that failed. Before, it was dropped, and a sync whose sidecar did
// not close reported a success.
// Concurrency: see RootOptions; the sidecar is closed when the command ends.
//
// Time: O(1) | Space: O(1) to build. RunE: O(1) | O(1), plus the opening of
// the sidecar (Index.IndexSync) and the sync.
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
			sidecar, err := opts.deps.Index.IndexSync(cmd.Context(), opts.Config, f.dbPath, f.fast)
			if err != nil {
				return err
			}
			closed := false
			defer func() {
				if !closed {
					_ = sidecar.Close() // on the way out of a panic
				}
			}()
			service := sidecar.New(nil)
			var result indexapp.SyncResult
			err = spin(cmd, opts, renderer.accent, "Syncing index", func() (err error) {
				result, err = service.Sync(cmd.Context(), syncOpts)
				return err
			})
			// The sidecar is closed before the result is printed: a sync
			// whose sidecar does not close has failed.
			closed = true
			if closeErr := sidecar.Close(); closeErr != nil {
				err = errors.Join(err, closeErr)
			}
			if err != nil {
				return err
			}
			out := cmd.OutOrStdout()
			return writeIndexSyncResult(out, newRenderer(out, false, opts.env), result, opts.JSONOutput)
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

// lockedWriter makes the writes to a stream that two goroutines share take
// turns: index watch prints the result of every sync on its stdout, where
// the flusher of the audit log (--audit-log -) writes its records too.
//
// Guarantees: a Write is whole on the stream before the next one starts, so
// a result written in one piece and a batch of records never interleave.
// Concurrency: safe for concurrent use; mu guards w.
type lockedWriter struct {
	mu sync.Mutex
	w  io.Writer
}

// Write writes p to the stream under the lock, and returns what the stream
// returned.
//
// Time: O(n) | Space: O(1), where n is len(p), plus the wait for the lock.
func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

// firstError is where the goroutines of the telemetry of an index watch
// leave a failure for the watch loop to report, instead of writing to
// stderr while the spinner draws there: the error callback of the metrics
// server, which calls it from its own goroutine, and the one of the audit
// log, which calls it from the goroutine of its flusher or of a sync whose
// records fill its buffer.
//
// Invariants: made with room for one error (make(firstError, 1)).
// Concurrency: keep and take may be called from any goroutine.
type firstError chan error

// keep keeps err, a failure, until take hands it to the watch loop.
//
// Requires: err is not nil: take answers nil when nothing waits.
// Guarantees: never blocks; of several errors before a take the first is
// kept and the others are dropped.
func (f firstError) keep(err error) {
	select {
	case f <- err:
	default:
	}
}

// take returns the error that waits, and nil when none does.
func (f firstError) take() error {
	select {
	case err := <-f:
		return err
	default:
		return nil
	}
}

// watchStreams is where an index watch reports, and what it has to report
// besides its syncs.
//
// Invariants: out wraps the stdout of the command and ui is the renderer of
// that stdout; env is the environment of the invocation, which decides the
// colour of stderr; auditSaid is the text of the audit failure reported
// last, "" before the first.
// Concurrency: out may be written from any goroutine; stderr is written by
// the goroutine of the watch loop alone, which is the one that draws the
// spinner on it, and auditSaid belongs to it too; metricsErr and auditErr
// are safe from any goroutine (firstError).
type watchStreams struct {
	out        *lockedWriter       // the results, and the audit log of --audit-log -
	ui         renderer            // styles the results
	stderr     io.Writer           // the spinner, the failures, the notices
	asJSON     bool                // --json
	env        func(string) string // the environment of the invocation
	metricsErr firstError          // the failure of the metrics server, until the loop reports it
	auditErr   firstError          // a failed flush of the audit log, until the loop reports it
	auditSaid  string              // the audit failure reported last
}

// reportMetrics writes the failure of the metrics server on stderr, as
// "metrics server error: <cause>", when one is waiting. The watch loop calls
// it between two syncs, and once more when it ends.
//
// Time: O(m) | Space: O(m), where m is the length of the error.
func (w *watchStreams) reportMetrics() {
	if err := w.metricsErr.take(); err != nil {
		_, _ = fmt.Fprintf(w.stderr, "metrics server error: %v\n", err)
	}
}

// reportAudit writes a failed flush of the audit log on stderr, as "audit
// log error: <cause>", the line the error of closing the log gets, when one
// is waiting and reads otherwise than the one reported last. The watch loop
// calls it where it calls reportMetrics, and the command once more after it
// closed the log.
//
// Guarantees: a destination that keeps failing the same way is reported
// once, not once for every tick of the flusher: a disk that stays full would
// otherwise write the same line for as long as the watch runs. The price is
// that the same failure, come back after the destination had recovered, is
// not reported a second time: the log tells of its failures only.
//
// Time: O(m) | Space: O(m), where m is the length of the error.
func (w *watchStreams) reportAudit() {
	if err := w.auditErr.take(); err != nil && err.Error() != w.auditSaid {
		w.auditSaid = err.Error()
		_, _ = fmt.Fprintf(w.stderr, "audit log error: %v\n", err)
	}
}

// newIndexWatchCmd builds `index watch`, which syncs the sidecar of --db
// again and again (indexapp.WatchLoop) until SIGINT or SIGTERM, optionally
// serving Prometheus metrics and writing an audit log of every sync.
//
// Guarantees: a failed sync is reported on stderr (writeWatchFailure), even
// with --quiet, and retried with backoff; the observers exist before the
// first sync and are stopped, then the sidecar closed, when the command
// ends. A flush of the audit log that fails while the watch runs is reported
// on stderr too (reportAudit), as the one that fails when the log is closed
// always was. Everything the command writes to stderr comes from the
// goroutine of its loop, and what it writes to stdout shares one lock with
// the audit log.
// Errors: those of schedule, before the repository is touched; those of
// opening the sidecar; those of openObservers; the loop's (the last sync
// error once --exit-after-errors is reached); the error of closing the
// sidecar when the watch ends, joined to the loop's, where it used to be
// dropped. A signal ends the command with no error, also when it arrives
// while the sidecar opens, unless the sidecar then fails to close. The loop
// waits between its syncs through the sleeper of the process
// (Index.Sleeper).
// Concurrency: see RootOptions; the metrics server and the audit flusher run
// on goroutines of the telemetry adapter, owned by the context of the
// command and stopped when it ends.
//
// Time: O(1) | Space: O(1) to build. RunE: O(n) | O(1), where n is the number
// of syncs it runs, plus the opening of the sidecar (Index.IndexSync) and of
// the observers (openObservers) and each sync.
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
		RunE: func(cmd *cobra.Command, _ []string) (err error) {
			// A supervisor stops the watcher with SIGTERM: cancel the context
			// so the current transaction finishes or rolls back, the audit
			// log is flushed and the database is closed cleanly.
			defer untilSignal(cmd, true)()
			ctx := cmd.Context()

			loop, syncOpts, err := f.schedule(opts)
			if err != nil {
				return err
			}
			loop.Sleeper = opts.deps.Index.Sleeper()

			sidecar, err := opts.deps.Index.IndexSync(ctx, opts.Config, f.dbPath, f.fast)
			if err != nil {
				if ctx.Err() != nil {
					// The signal came while the sidecar opened: the watch
					// ends as it does when one interrupts a sync.
					return nil
				}
				return err
			}
			defer func() {
				if closeErr := sidecar.Close(); closeErr != nil {
					err = errors.Join(err, closeErr)
				}
			}()

			stdout := cmd.OutOrStdout()
			streams := &watchStreams{
				out:        &lockedWriter{w: stdout},
				ui:         newRenderer(stdout, false, opts.env),
				stderr:     cmd.ErrOrStderr(),
				asJSON:     opts.JSONOutput,
				env:        opts.env,
				metricsErr: make(firstError, 1),
				auditErr:   make(firstError, 1),
			}
			observer, closeObservers, err := f.openObservers(ctx, opts.deps.Index, streams)
			if err != nil {
				return err
			}
			defer closeObservers()
			return f.run(ctx, loop, sidecar.New(observer), syncOpts, streams)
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

// schedule checks the flags of a watch and returns its loop, with the
// schedule set and nothing to run yet (run adds that), and the options of
// each of its syncs.
//
// Errors, in this order: indexapp.WatchLoop.Validate's
// (indexapp.ErrInvalidInterval without --once and with an interval that is
// not positive, indexapp.ErrInvalidJitter for a negative jitter), then a
// validation error for a negative --exit-after-errors; those of syncOptions.
// Concurrency: see RootOptions.
func (f *indexWatchFlags) schedule(opts *RootOptions) (*indexapp.WatchLoop, indexapp.SyncOptions, error) {
	loop := &indexapp.WatchLoop{
		Interval:        f.interval,
		Jitter:          f.jitter,
		Once:            f.once,
		ExitAfterErrors: f.exitAfterErrors,
	}
	if err := loop.Validate(); err != nil {
		return nil, indexapp.SyncOptions{}, err
	}
	if f.exitAfterErrors < 0 {
		return nil, indexapp.SyncOptions{}, validationError(errors.New("--exit-after-errors must be >= 0"))
	}
	syncOpts, err := f.syncOptions(opts)
	return loop, syncOpts, err
}

// openObservers starts what --metrics-addr and --audit-log ask for and
// returns the observer that feeds them (nil without either: the syncs then
// report nothing) and the function that ends them: it closes the audit log,
// reports a flush that failed since the loop last looked (reportAudit: the
// flusher has ended by then) and prints the error of the close on stderr
// ("audit log error: <cause>"), then stops the metrics server.
//
// Guarantees: on an error nothing it started is left running. The observers
// are added only once they exist: the Deps never hand back a typed nil,
// which an Observer interface would hold as a non-nil value that crashes on
// the first callback. Without --quiet the address the metrics server bound
// is announced on stderr.
// Errors: those of starting the metrics server (a non-loopback address
// without --metrics-allow-public exits 1, as the characterization pins) and
// of opening the audit log.
// Concurrency: called before the loop starts; the function it returns is
// called once, after the loop ended.
//
// Time: O(1) | Space: O(1), plus the start of the metrics server and the
// opening of the audit log. The returned function: O(1) | O(1), plus the
// last flush of the audit log and the stop of the metrics server.
func (f *indexWatchFlags) openObservers(ctx context.Context, index Index, streams *watchStreams) (indexapp.Observer, func(), error) {
	var observers []indexapp.Observer
	stopMetrics := func() error { return nil }
	if strings.TrimSpace(f.metricsAddr) != "" {
		metrics, err := index.ServeMetrics(ctx, f.metricsAddr, f.metricsPublic, streams.metricsErr.keep)
		if err != nil {
			return nil, nil, err
		}
		stopMetrics = metrics.Stop
		if !f.quiet {
			_, _ = fmt.Fprintf(streams.stderr, "metrics: serving /metrics on %s\n", metrics.Addr)
		}
		observers = append(observers, metrics.Observer)
	}
	var auditLog io.Closer
	if strings.TrimSpace(f.auditLog) != "" {
		audit, err := index.OpenAuditLog(ctx, AuditLogOptions{Path: f.auditLog, Stdout: streams.out, Flush: f.auditFlush, OnError: streams.auditErr.keep})
		if err != nil {
			_ = stopMetrics()
			return nil, nil, err
		}
		auditLog = audit.Closer
		observers = append(observers, audit.Observer)
	}
	return indexapp.NewCombinedObserver(observers...), func() {
		if auditLog != nil {
			err := auditLog.Close()
			streams.reportAudit()
			if err != nil {
				_, _ = fmt.Fprintf(streams.stderr, "audit log error: %v\n", err)
			}
		}
		_ = stopMetrics()
	}, nil
}

// run gives loop what it runs and reports, and runs it until ctx ends or it
// gives up: each sync of service behind the spinner (unless --quiet), each
// result on stdout (unless --quiet, or --only-changes for a sync that
// applied nothing), each failure on stderr.
//
// Guarantees: a failure of the metrics server, and a failed flush of the
// audit log, are reported on stderr before the next sync, and once more
// when the loop ends, never while the spinner draws.
// Errors: those of the loop (indexapp.WatchLoop.Run).
// Concurrency: the callbacks run on the goroutine of the loop, one at a
// time; while the spinner draws, the sync itself runs on a goroutine of its
// own (withSpinner).
//
// Time: O(n) | Space: O(1), where n is the number of syncs, plus each sync.
func (f *indexWatchFlags) run(ctx context.Context, loop *indexapp.WatchLoop, service IndexSyncer, syncOpts indexapp.SyncOptions, streams *watchStreams) error {
	spinning := spinnerEnabled(streams.stderr, streams.asJSON, streams.env) && !f.quiet
	label := newRenderer(streams.stderr, streams.asJSON, streams.env).accent("Syncing index")
	loop.Sync = func(ctx context.Context) (indexapp.SyncResult, error) {
		streams.reportMetrics()
		streams.reportAudit()
		var result indexapp.SyncResult
		err := withSpinner(streams.stderr, spinning, label, func() (err error) {
			result, err = service.Sync(ctx, syncOpts)
			return err
		})
		return result, err
	}
	loop.OnResult = func(result indexapp.SyncResult) error {
		if f.quiet || (f.onlyChanges && !result.Changed()) {
			return nil
		}
		return writeIndexSyncResult(streams.out, streams.ui, result, streams.asJSON)
	}
	loop.OnError = func(failure indexapp.WatchFailure) {
		writeWatchFailure(streams.stderr, failure, streams.asJSON, streams.env)
	}
	err := loop.Run(ctx)
	streams.reportMetrics()
	streams.reportAudit()
	return err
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

// writeIndexSyncResult prints the outcome of one sync on out, styled by ui:
// indexSyncOutput with asJSON, else one "key: value" line per fact.
//
// Guarantees: one write to out, so a result never interleaves with what
// another goroutine writes to a stream both share (lockedWriter).
// Errors: the writer's.
// Concurrency: as safe as out; index watch calls it from the goroutine of
// its loop, one sync at a time.
//
// Time: O(1) | Space: O(1), plus the one write.
func writeIndexSyncResult(out io.Writer, ui renderer, result indexapp.SyncResult, asJSON bool) error {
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
	// The rows are put together first, so that the result is one write.
	var text bytes.Buffer
	text.Grow(512)
	_ = writeRows(&text, ui, append(rows, [2]string{"Last Commit", last}))
	_, err := out.Write(text.Bytes())
	return err
}

// writeWatchFailure reports a failed sync of index watch on w, whatever
// --quiet says: with asJSON one JSON Lines event, unindented, with the kind
// the error would exit with, else a warning line with the count of
// consecutive errors and the delay before the retry, coloured as env allows
// (colorEnabled).
//
// Errors: none; a write that fails is dropped, as the next sync retries.
// Concurrency: called from the goroutine of the watch loop, one failure at a
// time.
//
// Time: O(m) | Space: O(m), where m is the length of the error message.
func writeWatchFailure(w io.Writer, failure indexapp.WatchFailure, asJSON bool, env func(string) string) {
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
	ui := newRenderer(w, false, env)
	_, _ = fmt.Fprintf(w, "%s: %v (consecutive errors: %d, retrying in %s)\n",
		ui.warn("index sync failed"), failure.Err, failure.ConsecutiveErrors, failure.RetryIn.Round(time.Millisecond))
}

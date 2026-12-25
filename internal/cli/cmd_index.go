package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/canonicaljson"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/sqliteindex"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/telemetry"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/spf13/cobra"
)

func newIndexCmd(opts *RootOptions) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "index",
		Short: "External index operations",
		Args:  groupArgs,
		RunE:  runHelp,
	}
	cmd.AddCommand(newIndexSyncCmd(opts), newIndexWatchCmd(opts))
	return cmd
}

// indexSyncFlags are the flags shared by `index sync` and `index watch`.
type indexSyncFlags struct {
	dbPath       string
	fetch        bool
	batchCommits int
	batchDocs    int
	fast         bool
	mode         string
	autoRebuild  bool
}

func (f *indexSyncFlags) register(cmd *cobra.Command) {
	cmd.Flags().StringVar(&f.dbPath, "db", "", "Path to SQLite index database")
	cmd.Flags().BoolVar(&f.fetch, "fetch", true, "Fetch remote updates before syncing")
	cmd.Flags().IntVar(&f.batchCommits, "batch-commits", 1, "Commits per SQLite transaction (>=1, history mode)")
	cmd.Flags().IntVar(&f.batchDocs, "batch-docs", indexapp.DefaultStateBatchSize, "Documents per SQLite transaction (>=1, state mode)")
	cmd.Flags().BoolVar(&f.fast, "fast", false, "Relax SQLite durability for faster indexing")
	cmd.Flags().StringVar(&f.mode, "mode", string(indexapp.ModeState), "Index source (history, state)")
	cmd.Flags().BoolVar(&f.autoRebuild, "auto-rebuild", false, "Reset and rebuild the index when its last indexed commit no longer exists (amend mode always does)")
}

func (f *indexSyncFlags) syncOptions(opts *RootOptions) (indexapp.SyncOptions, error) {
	if f.batchCommits <= 0 {
		return indexapp.SyncOptions{}, indexapp.ErrInvalidBatchCommits
	}
	if f.batchDocs <= 0 {
		return indexapp.SyncOptions{}, invalidFlagError("--batch-docs must be >= 1")
	}
	mode, err := indexapp.ParseMode(f.mode)
	if err != nil {
		return indexapp.SyncOptions{}, usageError{err: err}
	}
	return indexapp.SyncOptions{
		Fetch: f.fetch,
		// Amend mode rewrites history, so a vanished checkpoint is expected
		// there; in append mode it signals a rewrite and needs --auto-rebuild.
		AllowReset:     opts.HistoryMode == domain.HistoryModeAmend || f.autoRebuild,
		BatchCommits:   f.batchCommits,
		Mode:           mode,
		StateBatchSize: f.batchDocs,
	}, nil
}

func (f *indexSyncFlags) openStore() (*sqliteindex.Store, error) {
	return sqliteindex.OpenWithOptions(f.dbPath, sqliteindex.OpenOptions{Fast: f.fast})
}

func invalidFlagError(message string) error {
	return ExitError{Code: ExitInvalid, Kind: KindValidation, Message: message}
}

func newIndexSyncService(opts *RootOptions, store *sqliteindex.Store) *indexapp.SyncService {
	gitStore := newGitStore(opts)
	return indexapp.NewSyncService(
		gitStore,
		gitStore,
		store,
		canonicaljson.Canonicalizer{},
		txv3.Decoder{},
		jsonpatch.Patcher{},
		hash.SHA256{},
	).WithIndexSpecReader(gitStore)
}

func newIndexSyncCmd(opts *RootOptions) *cobra.Command {
	var flags indexSyncFlags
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
			syncOpts, err := flags.syncOptions(opts)
			if err != nil {
				return err
			}
			store, err := flags.openStore()
			if err != nil {
				return err
			}
			defer func() {
				_ = store.Close()
			}()
			service := newIndexSyncService(opts, store)

			var result indexapp.SyncResult
			spin := spinnerEnabled(cmd.ErrOrStderr(), opts.JSONOutput)
			label := newRenderer(cmd.ErrOrStderr(), opts.JSONOutput).accent("Syncing index")
			err = withSpinner(cmd.Context(), cmd.ErrOrStderr(), spin, label, func() error {
				var err error
				result, err = service.Sync(cmd.Context(), opts.RepoPath, syncOpts)
				return err
			})
			if err != nil {
				return err
			}
			return writeIndexSyncResult(cmd, result, opts.JSONOutput)
		},
	}
	flags.register(cmd)
	if err := cmd.MarkFlagRequired("db"); err != nil {
		return cmd
	}
	return cmd
}

func newIndexWatchCmd(opts *RootOptions) *cobra.Command {
	var flags indexSyncFlags
	var interval time.Duration
	var onlyChanges bool
	var once bool
	var jitter time.Duration
	var quiet bool
	var exitAfterErrors int
	var metricsAddr string
	var metricsAllowPublic bool
	var auditLogPath string
	var auditFlushInterval time.Duration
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
			if !once && interval <= 0 {
				return indexapp.ErrInvalidInterval
			}
			if jitter < 0 {
				return indexapp.ErrInvalidJitter
			}
			if exitAfterErrors < 0 {
				return invalidFlagError("--exit-after-errors must be >= 0")
			}
			syncOpts, err := flags.syncOptions(opts)
			if err != nil {
				return err
			}

			// A supervisor stops the watcher with SIGTERM: cancel the context
			// so the current transaction finishes or rolls back, the audit
			// log is flushed and the database is closed cleanly.
			ctx, stop := signal.NotifyContext(commandContext(cmd), os.Interrupt, syscall.SIGTERM)
			defer stop()

			store, err := flags.openStore()
			if err != nil {
				return err
			}
			defer func() {
				_ = store.Close()
			}()
			service := newIndexSyncService(opts, store)

			var metrics *telemetry.Metrics
			if strings.TrimSpace(metricsAddr) != "" {
				metrics = telemetry.NewMetrics()
				addr, stopMetrics, err := metrics.RunServer(ctx, telemetry.ServerConfig{
					Addr:        metricsAddr,
					AllowPublic: metricsAllowPublic,
				}, func(err error) {
					_, _ = fmt.Fprintf(cmd.ErrOrStderr(), "metrics server error: %v\n", err)
				})
				if err != nil {
					return err
				}
				defer func() {
					_ = stopMetrics()
				}()
				if !quiet {
					_, _ = fmt.Fprintf(cmd.ErrOrStderr(), "metrics: serving /metrics on %s\n", addr)
				}
			}

			var audit *telemetry.AuditLogger
			if strings.TrimSpace(auditLogPath) != "" {
				audit, err = telemetry.NewAuditLogger(telemetry.AuditOptions{
					Path:          auditLogPath,
					Stdout:        cmd.OutOrStdout(),
					FlushInterval: auditFlushInterval,
				})
				if err != nil {
					return err
				}
				audit.Start(ctx, auditFlushInterval)
				defer func() {
					_ = audit.Close()
				}()
			}

			// Build the observer list explicitly: a typed-nil *Metrics or
			// *AuditLogger wrapped into an Observer interface compares != nil
			// and would crash on the first callback.
			var observers []indexapp.Observer
			if metrics != nil {
				observers = append(observers, metrics)
			}
			if audit != nil {
				observers = append(observers, audit)
			}
			if observer := indexapp.NewCombinedObserver(observers...); observer != nil {
				service.SetObserver(observer)
			}

			spin := spinnerEnabled(cmd.ErrOrStderr(), opts.JSONOutput) && !quiet
			label := newRenderer(cmd.ErrOrStderr(), opts.JSONOutput).accent("Syncing index")
			loop := &indexapp.WatchLoop{
				Interval:        interval,
				Jitter:          jitter,
				Once:            once,
				ExitAfterErrors: exitAfterErrors,
				Sync: func(ctx context.Context) (indexapp.SyncResult, error) {
					var result indexapp.SyncResult
					err := withSpinner(ctx, cmd.ErrOrStderr(), spin, label, func() error {
						var err error
						result, err = service.Sync(ctx, opts.RepoPath, syncOpts)
						return err
					})
					return result, err
				},
				OnResult: func(result indexapp.SyncResult) error {
					if quiet || (onlyChanges && !hasIndexChanges(result)) {
						return nil
					}
					return writeIndexSyncResult(cmd, result, opts.JSONOutput)
				},
				OnError: func(failure indexapp.WatchFailure) {
					writeWatchFailure(cmd.ErrOrStderr(), failure, opts.JSONOutput)
				},
			}
			return loop.Run(ctx)
		},
	}
	flags.register(cmd)
	cmd.Flags().DurationVar(&interval, "interval", 5*time.Second, "Polling interval for sync")
	cmd.Flags().BoolVar(&onlyChanges, "only-changes", false, "Only emit output when new data is applied")
	cmd.Flags().BoolVar(&once, "once", false, "Run a single sync and exit")
	cmd.Flags().DurationVar(&jitter, "jitter", 0, "Add random jitter to the polling interval")
	cmd.Flags().BoolVar(&quiet, "quiet", false, "Suppress output (errors are still reported)")
	cmd.Flags().IntVar(&exitAfterErrors, "exit-after-errors", 0, "Exit after N consecutive sync errors (0 keeps retrying with backoff)")
	cmd.Flags().StringVar(&metricsAddr, "metrics-addr", "", "Bind Prometheus /metrics on host:port (use 'auto' for 127.0.0.1:9090). Empty disables metrics.")
	cmd.Flags().BoolVar(&metricsAllowPublic, "metrics-allow-public", false, "Allow binding the metrics endpoint to a non-loopback host (off by default).")
	cmd.Flags().StringVar(&auditLogPath, "audit-log", "", "Append JSON Lines audit records to the given path ('-' for stdout). Empty disables the audit log.")
	cmd.Flags().DurationVar(&auditFlushInterval, "audit-flush-interval", time.Second, "Interval between buffered audit-log flushes.")
	if err := cmd.MarkFlagRequired("db"); err != nil {
		return cmd
	}
	return cmd
}

func commandContext(cmd *cobra.Command) context.Context {
	if ctx := cmd.Context(); ctx != nil {
		return ctx
	}
	return context.Background()
}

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

func writeIndexSyncResult(cmd *cobra.Command, result indexapp.SyncResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		payload := indexSyncOutput{
			Reset:            result.Reset,
			Fetched:          result.Fetched,
			Commits:          result.Commits,
			TxsApplied:       result.TxsApplied,
			DocsUpserted:     result.DocsUpserted,
			DocsDeleted:      result.DocsDeleted,
			Collections:      result.Collections,
			LastCommit:       result.LastCommit,
			UniqueViolations: result.UniqueViolations,
		}
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		return encoder.Encode(payload)
	}

	ui := newRenderer(out, asJSON)
	state := ui.dim("idle")
	if result.TxsApplied > 0 || result.Commits > 0 {
		state = ui.ok("applied")
	}
	if err := writeKV(out, ui, "Status", state); err != nil {
		return err
	}
	if result.Reset {
		if err := writeKV(out, ui, "Reset", ui.warn("true")); err != nil {
			return err
		}
	}
	if err := writeKV(out, ui, "Fetched", fmt.Sprintf("%t", result.Fetched)); err != nil {
		return err
	}
	if err := writeKV(out, ui, "Commits", fmt.Sprintf("%d", result.Commits)); err != nil {
		return err
	}
	if err := writeKV(out, ui, "Txs Applied", fmt.Sprintf("%d", result.TxsApplied)); err != nil {
		return err
	}
	if err := writeKV(out, ui, "Docs Upserted", fmt.Sprintf("%d", result.DocsUpserted)); err != nil {
		return err
	}
	if err := writeKV(out, ui, "Docs Deleted", fmt.Sprintf("%d", result.DocsDeleted)); err != nil {
		return err
	}
	if err := writeKV(out, ui, "Collections", fmt.Sprintf("%d", result.Collections)); err != nil {
		return err
	}
	if result.UniqueViolations > 0 {
		value := ui.warn(fmt.Sprintf("%d (see table ledger_index_violations)", result.UniqueViolations))
		if err := writeKV(out, ui, "Unique Violations", value); err != nil {
			return err
		}
	}
	if result.LastCommit == "" {
		if err := writeKV(out, ui, "Last Commit", ui.dim("(none)")); err != nil {
			return err
		}
		return nil
	}
	return writeKV(out, ui, "Last Commit", result.LastCommit)
}

// writeWatchFailure reports a failed watch iteration on stderr. It is always
// written, --quiet only silences the per-sync summaries.
func writeWatchFailure(w io.Writer, failure indexapp.WatchFailure, asJSON bool) {
	if asJSON {
		payload := struct {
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
		}
		_ = json.NewEncoder(w).Encode(payload)
		return
	}
	ui := newRenderer(w, false)
	_, _ = fmt.Fprintf(w, "%s: %v (consecutive errors: %d, retrying in %s)\n",
		ui.warn("index sync failed"), failure.Err, failure.ConsecutiveErrors, failure.RetryIn.Round(time.Millisecond))
}

func hasIndexChanges(result indexapp.SyncResult) bool {
	return result.Commits > 0 || result.TxsApplied > 0 || result.DocsUpserted > 0 || result.DocsDeleted > 0
}

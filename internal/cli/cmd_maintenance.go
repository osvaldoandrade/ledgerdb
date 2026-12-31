package cli

import (
	"context"
	"fmt"
	"strings"

	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/spf13/cobra"
)

// GarbageCollector is what `maintenance gc` runs git gc on the repository
// of the invocation through: its store, which the composition root hands
// over as it is.
type GarbageCollector interface {
	// RunGC runs git gc on the repository while holding its lock
	// exclusively. prune is the expiry git gives unreachable objects, a git
	// date such as "now" or "2.weeks.ago"; a blank one keeps git's default.
	RunGC(ctx context.Context, prune string) error
}

// newMaintenanceGCCmd builds `maintenance gc`, which runs git gc under the
// exclusive repository lock (GarbageCollector.RunGC) behind the spinner and
// confirms it (writeGCResult).
//
// Guarantees: the store gets --prune trimmed. A blank one stays blank and
// keeps git's default expiry (gc.pruneExpire, two weeks), which protects
// the objects of tools that do not take the LedgerDB repository lock;
// "now" prunes at once.
// Errors: domain.ErrRepoPathRequired for a blank repository, before the
// store is asked; the store's, as they are: domain.ErrInvalidPrune for a
// --prune git does not read as a date, domain.ErrRepoBusy when writers keep
// the lock, git's other failures.
// Concurrency: see RootOptions; the lock makes writers of every process wait
// for the gc.
// Why no use case: one would check the blank path, trim the expiry and
// forward the call, which is all the command does.
//
// Time: O(1) | Space: O(1) to build. RunE: O(p) | O(p), where p is the length
// of --prune, plus the gc.
func newMaintenanceGCCmd(opts *RootOptions) *cobra.Command {
	var prune string
	cmd := &cobra.Command{
		Use:   "gc",
		Short: "Run git garbage collection",
		Long: "Run git garbage collection under the exclusive repository lock: it waits for " +
			"in-flight writes and holds new ones until it finishes (a writer waits up to 30s, " +
			"then fails with a repository busy error).",
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			store := opts.deps.Maintenance.GarbageCollector(opts.Config)
			err := spin(cmd, opts, renderer.accent, "Running git gc", func() error {
				if err := domain.RequireRepoPath(opts.RepoPath); err != nil {
					return err
				}
				return store.RunGC(cmd.Context(), strings.TrimSpace(prune))
			})
			if err != nil {
				return err
			}
			return writeGCResult(cmd, prune, opts)
		},
	}
	cmd.Flags().StringVar(&prune, "prune", "",
		"Prune unreachable objects older than this date (git gc --prune). Default: git's own expiry "+
			"(gc.pruneExpire, 2 weeks), which keeps objects of in-flight writes from other tools; "+
			"\"now\" prunes everything unreachable (gc waits for LedgerDB writers either way)")
	return cmd
}

// Snapshotter is what `maintenance snapshot` calls on its use case, which is
// bound to the repository of the invocation and follows its history mode.
// maintenanceapp.SnapshotService implements it.
type Snapshotter interface {
	// Snapshot writes a snapshot transaction for every stream that opts
	// selects and reports what it wrote and skipped.
	Snapshot(ctx context.Context, opts maintenanceapp.SnapshotOptions) (maintenanceapp.SnapshotResult, error)
}

// newMaintenanceSnapshotCmd builds `maintenance snapshot`, which writes a
// snapshot transaction at the head of every document whose read replays
// more than --threshold transactions (maintenanceapp.SnapshotService.Snapshot),
// under auto-sync and behind the spinner, and prints the tally
// (writeSnapshotResult). With --dry-run it only lists the candidates, and
// exchanges nothing with origin.
//
// Errors: maintenanceapp.ErrInvalidThreshold for a --threshold below 1 and
// ErrInvalidMax for a negative --max, in that order, before a stream is
// read and before anything is exchanged with origin; those of the lister
// and of the automatic fetch and sync. A stream that cannot be snapshotted
// is an issue of the result, not an error.
// Concurrency: see RootOptions.
// Why the command checks the two flags the use case checks again: under
// auto-sync the use case runs between the fetch and the sync, and a mistake
// in a flag would be reported only once origin had been fetched; the two
// comparisons cost a run without a mistake nothing a measurement shows.
//
// Time: O(1) | Space: O(1) to build. RunE: O(i) | O(i), where i is the number
// of issues, plus the snapshots and the sync.
func newMaintenanceSnapshotCmd(opts *RootOptions) *cobra.Command {
	var f maintenanceapp.SnapshotOptions
	cmd := &cobra.Command{
		Use:   "snapshot",
		Short: "Create snapshot txs for long patch chains",
		Long: `Write a snapshot transaction (op merge, holding the whole document) at the
head of every document whose read would replay more than --threshold
transactions since its newest self-contained one. Reads and index rebuilds
then start from the snapshot. --max caps the snapshots written in one run,
and --dry-run only lists the candidates.

Snapshots are ordinary writes: by default they fetch origin first and sync
afterwards (see --sync).`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := f.Validate(); err != nil {
				return err
			}
			service := opts.deps.Maintenance.SnapshotService(opts.Config)
			snapshot := func() error {
				var result maintenanceapp.SnapshotResult
				err := spin(cmd, opts, renderer.accent, "Creating snapshots", func() (err error) {
					result, err = service.Snapshot(cmd.Context(), f)
					return err
				})
				if err != nil {
					return err
				}
				return writeSnapshotResult(cmd, result, opts)
			}
			if f.DryRun {
				// A dry run writes nothing, so it has nothing to fetch for
				// and nothing to publish.
				return snapshot()
			}
			return runWithAutoSync(cmd, opts, snapshot)
		},
	}
	flags := cmd.Flags()
	flags.IntVar(&f.Threshold, "threshold", 50, "Snapshot a document when a read would replay more than this many transactions")
	flags.IntVar(&f.Max, "max", 0, "Maximum snapshots to create (0 = unlimited)")
	flags.BoolVar(&f.DryRun, "dry-run", false, "Report snapshot candidates without writing")
	return cmd
}

// snapshotOutput is the JSON of `maintenance snapshot`: the tally of the
// run and the streams that could not be snapshotted.
//
// Invariants: Issues is absent when there is none.
type snapshotOutput struct {
	Streams     int           `json:"streams"`
	Processed   int           `json:"processed"`
	Snapshotted int           `json:"snapshotted"`
	Planned     int           `json:"planned"`
	Skipped     int           `json:"skipped"`
	Truncated   bool          `json:"truncated"`
	DryRun      bool          `json:"dry_run"`
	Issues      []issueOutput `json:"issues,omitempty"`
}

// gcOutput is the JSON of `maintenance gc`: always status "ok", since a
// failed gc is an error, and the --prune it ran with, absent without one.
type gcOutput struct {
	Status string `json:"status"`
	Prune  string `json:"prune,omitempty"`
}

// writeSnapshotResult prints the tally of a snapshot run on the stdout of
// cmd: snapshotOutput with --json, else a progress bar of the streams
// examined, the tally, and one line per issue.
//
// Errors: the writer's; no line is written after the first error.
// Concurrency: see RootOptions.
//
// Time: O(i) | Space: O(i) with --json, O(1) without, where i is the number
// of issues.
func writeSnapshotResult(cmd *cobra.Command, result maintenanceapp.SnapshotResult, opts *RootOptions) error {
	out := cmd.OutOrStdout()
	if opts.JSONOutput {
		return writeJSON(out, snapshotOutput{
			Streams:     result.Streams,
			Processed:   result.Processed,
			Snapshotted: result.Snapshotted,
			Planned:     result.Planned,
			Skipped:     result.Skipped,
			Truncated:   result.Truncated,
			DryRun:      result.DryRun,
			Issues:      issueOutputs(result.Issues),
		})
	}

	w := newLineWriter(out, opts.env)
	if result.Streams > 0 {
		ratio := float64(result.Processed) / float64(result.Streams)
		w.printf("%s %s %d/%d\n", w.ui.key("Progress"), w.ui.bar(24, ratio), result.Processed, result.Streams)
	}
	w.printf("Streams: %d, Processed: %d, Snapshotted: %d, Planned: %d, Skipped: %d, Issues: %d\n",
		result.Streams, result.Processed, result.Snapshotted, result.Planned, result.Skipped, len(result.Issues))
	if result.DryRun {
		w.line("Dry Run: true")
	}
	if result.Truncated {
		w.line("Truncated: true")
	}
	w.issues(w.ui, result.Issues)
	return w.end()
}

// writeGCResult confirms a gc on the stdout of cmd: gcOutput with --json,
// else "GC complete", with the --prune value, trimmed, when one was given.
//
// Errors: the writer's.
// Concurrency: see RootOptions.
//
// Time: O(p) | Space: O(p), where p is the length of the --prune value.
func writeGCResult(cmd *cobra.Command, prune string, opts *RootOptions) error {
	out := cmd.OutOrStdout()
	prune = strings.TrimSpace(prune)
	if opts.JSONOutput {
		return writeJSON(out, gcOutput{Status: "ok", Prune: prune})
	}
	ui := newRenderer(out, false, opts.env)
	if prune == "" {
		_, err := fmt.Fprintln(out, ui.ok("GC complete"))
		return err
	}
	_, err := fmt.Fprintf(out, "%s (prune=%s)\n", ui.ok("GC complete"), prune)
	return err
}

package cli

import (
	"encoding/json"
	"fmt"
	"strings"

	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/canonicaljson"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/ident"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
	"github.com/spf13/cobra"
)

func newMaintenanceCmd(opts *RootOptions) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "maintenance",
		Short: "Repository maintenance operations",
		Args:  groupArgs,
		RunE:  runHelp,
	}
	cmd.AddCommand(newMaintenanceGCCmd(opts), newMaintenanceSnapshotCmd(opts))
	return cmd
}

func newMaintenanceGCCmd(opts *RootOptions) *cobra.Command {
	var prune string
	cmd := &cobra.Command{
		Use:   "gc",
		Short: "Run git garbage collection",
		Long: "Run git garbage collection under the exclusive repository lock: it waits for " +
			"in-flight writes and holds new ones until it finishes (a writer waits up to 30s, " +
			"then fails with a repository busy error).",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			service := maintenanceapp.NewGCService(newGitStore(opts))
			spin := spinnerEnabled(cmd.ErrOrStderr(), opts.JSONOutput)
			label := newRenderer(cmd.ErrOrStderr(), opts.JSONOutput).accent("Running git gc")
			err := withSpinner(cmd.Context(), cmd.ErrOrStderr(), spin, label, func() error {
				return service.GC(cmd.Context(), opts.RepoPath, maintenanceapp.GCOptions{Prune: prune})
			})
			if err != nil {
				return err
			}
			return writeGCResult(cmd, prune, opts.JSONOutput)
		},
	}
	cmd.Flags().StringVar(&prune, "prune", "",
		"Prune unreachable objects older than this date (git gc --prune). Default: git's own expiry "+
			"(gc.pruneExpire, 2 weeks), which keeps objects of in-flight writes from other tools; "+
			"\"now\" prunes everything unreachable (gc waits for LedgerDB writers either way)")
	return cmd
}

func newMaintenanceSnapshotCmd(opts *RootOptions) *cobra.Command {
	var threshold int
	var max int
	var dryRun bool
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
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			idGen := ident.NewULIDGenerator()
			store := newGitStore(opts)
			service := maintenanceapp.NewSnapshotService(
				store,
				store,
				store,
				canonicaljson.Canonicalizer{},
				txv3.Encoder{},
				txv3.Decoder{},
				jsonpatch.Patcher{},
				hash.SHA256{},
				platform.RealClock{},
				idGen,
				opts.HistoryMode,
			)
			return runWithAutoSync(cmd, opts, store, func() error {
				var result maintenanceapp.SnapshotResult
				spin := spinnerEnabled(cmd.ErrOrStderr(), opts.JSONOutput)
				label := newRenderer(cmd.ErrOrStderr(), opts.JSONOutput).accent("Creating snapshots")
				err := withSpinner(cmd.Context(), cmd.ErrOrStderr(), spin, label, func() error {
					var err error
					result, err = service.Snapshot(cmd.Context(), opts.RepoPath, maintenanceapp.SnapshotOptions{
						Threshold: threshold,
						Max:       max,
						DryRun:    dryRun,
					})
					return err
				})
				if err != nil {
					return err
				}
				return writeSnapshotResult(cmd, result, opts.JSONOutput)
			})
		},
	}
	cmd.Flags().IntVar(&threshold, "threshold", 50, "Snapshot a document when a read would replay more than this many transactions")
	cmd.Flags().IntVar(&max, "max", 0, "Maximum snapshots to create (0 = unlimited)")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Report snapshot candidates without writing")
	return cmd
}

type snapshotOutput struct {
	Streams     int                   `json:"streams"`
	Processed   int                   `json:"processed"`
	Snapshotted int                   `json:"snapshotted"`
	Planned     int                   `json:"planned"`
	Skipped     int                   `json:"skipped"`
	Truncated   bool                  `json:"truncated"`
	DryRun      bool                  `json:"dry_run"`
	Issues      []snapshotIssueOutput `json:"issues,omitempty"`
}

type snapshotIssueOutput struct {
	StreamPath string `json:"stream_path"`
	Code       string `json:"code"`
	Message    string `json:"message"`
}

type gcOutput struct {
	Status string `json:"status"`
	Prune  string `json:"prune,omitempty"`
}

func writeSnapshotResult(cmd *cobra.Command, result maintenanceapp.SnapshotResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		payload := snapshotOutput{
			Streams:     result.Streams,
			Processed:   result.Processed,
			Snapshotted: result.Snapshotted,
			Planned:     result.Planned,
			Skipped:     result.Skipped,
			Truncated:   result.Truncated,
			DryRun:      result.DryRun,
			Issues:      make([]snapshotIssueOutput, 0, len(result.Issues)),
		}
		for _, issue := range result.Issues {
			payload.Issues = append(payload.Issues, snapshotIssueOutput{
				StreamPath: issue.StreamPath,
				Code:       issue.Code,
				Message:    issue.Message,
			})
		}
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		return encoder.Encode(payload)
	}

	ui := newRenderer(out, asJSON)
	if result.Streams > 0 {
		ratio := float64(result.Processed) / float64(result.Streams)
		if _, err := fmt.Fprintf(out, "%s %s %d/%d\n", ui.key("Progress"), ui.bar(24, ratio), result.Processed, result.Streams); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintf(out, "Streams: %d, Processed: %d, Snapshotted: %d, Planned: %d, Skipped: %d, Issues: %d\n",
		result.Streams, result.Processed, result.Snapshotted, result.Planned, result.Skipped, len(result.Issues)); err != nil {
		return err
	}
	if result.DryRun {
		if _, err := fmt.Fprintln(out, "Dry Run: true"); err != nil {
			return err
		}
	}
	if result.Truncated {
		if _, err := fmt.Fprintln(out, "Truncated: true"); err != nil {
			return err
		}
	}
	for _, issue := range result.Issues {
		code := issue.Code
		if ui.color {
			code = ui.err(code)
		}
		if _, err := fmt.Fprintf(out, "- %s [%s] %s\n", issue.StreamPath, code, issue.Message); err != nil {
			return err
		}
	}
	return nil
}

func writeGCResult(cmd *cobra.Command, prune string, asJSON bool) error {
	out := cmd.OutOrStdout()
	prune = strings.TrimSpace(prune)
	if asJSON {
		payload := gcOutput{
			Status: "ok",
			Prune:  prune,
		}
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		return encoder.Encode(payload)
	}
	if prune == "" {
		ui := newRenderer(out, asJSON)
		_, err := fmt.Fprintln(out, ui.ok("GC complete"))
		return err
	}
	ui := newRenderer(out, asJSON)
	_, err := fmt.Fprintf(out, "%s (prune=%s)\n", ui.ok("GC complete"), prune)
	return err
}

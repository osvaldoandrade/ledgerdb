package cli

import (
	"context"
	"errors"
	"fmt"
	"time"

	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/spf13/cobra"
)

// MaintenanceRunner is what `maintenance run` and the automatic maintenance
// of serve call on their use case, which is bound to the repository of the
// invocation. maintenanceapp.RunService implements it.
type MaintenanceRunner interface {
	// Run packs, expires and checks the repository and its sidecar as opts
	// says, and returns the record of the run, also when a step failed.
	Run(ctx context.Context, opts maintenanceapp.RunOptions) (maintenanceapp.RunResult, error)
}

// newMaintenanceRunCmd builds `maintenance run`, which packs, expires,
// prunes and checks the repository under the exclusive lock, then compacts
// the sidecar of --db (maintenanceapp.RunService.Run), behind the spinner,
// and prints the outcome of every step (writeMaintenanceRunResult).
//
// Errors: maintenanceapp.ErrFsckFailed becomes a conflict (exit 4) after the
// result is printed; domain.ErrRepoBusy in the chain when writers held the
// lock past --lock-timeout, exit 4 and retryable; domain.ErrRepoPathRequired
// for a blank --repo, exit 2; the first failure of a step, wrapped, exit 1.
// Concurrency: see RootOptions; the lock makes writers of every process wait
// for the git steps.
// Why its own pre-run (bind): maintenance must run on a repository whose
// db.yaml is damaged or missing, so it resolves --repo but does not load the
// manifest.
//
// Time: O(s) | Space: O(s) for the command, where s is the number of steps,
// plus the git commands.
func newMaintenanceRunCmd(opts *RootOptions) *cobra.Command {
	var f maintenanceapp.RunOptions
	cmd := &cobra.Command{
		Use:   "run",
		Short: "Pack refs and objects, expire reflogs, prune safely and compact the index",
		Long: `Runs routine repository maintenance while holding the exclusive repository
lock (writers wait; the command fails with "repository is busy" after
--lock-timeout):

  1. git pack-refs --all
  2. git reflog expire --expire=` + maintenanceapp.ReflogExpire + ` --all
  3. git repack: geometric (git >= 2.33, incremental otherwise); with --full,
     one pack of everything reachable plus a cruft pack (git >= 2.37) that
     keeps recently unreachable objects; then pack files and indexes left
     without their counterpart (no reader uses them) are deleted once they
     are an hour old
  4. git prune --expire=` + maintenanceapp.UnreachableExpire + ` (skipped when nothing is left loose)
  5. git fsck --connectivity-only, with --fsck
  6. SQLite PRAGMA wal_checkpoint(TRUNCATE) and PRAGMA optimize, with --db

Unreachable objects younger than ` + maintenanceapp.UnreachableExpire + ` are always kept. The outcome
is recorded in <git dir>/` + domain.MaintenanceRecordFile + ` (read by "ledgerdb doctor").
A failing fsck exits with code 4 after printing the result.`,
		Args:              noArgs,
		PersistentPreRunE: opts.bind,
		RunE: func(cmd *cobra.Command, _ []string) error {
			service := opts.deps.Maintenance.RunService(opts.Config)
			var result maintenanceapp.RunResult
			err := spin(cmd, opts.JSONOutput, renderer.accent, "Running maintenance", func() (err error) {
				result, err = service.Run(cmd.Context(), f)
				return err
			})
			// The result explains what fsck found; the exit code flags it like
			// other integrity failures.
			if err != nil && !errors.Is(err, maintenanceapp.ErrFsckFailed) {
				return err
			}
			if writeErr := writeMaintenanceRunResult(cmd, result, opts.JSONOutput); writeErr != nil {
				return writeErr
			}
			if err != nil {
				return ExitError{Code: ExitConflict, Kind: KindConflict, Err: err}
			}
			return nil
		},
	}
	flags := cmd.Flags()
	flags.StringVar(&f.DBPath, "db", "", "Path to the SQLite index sidecar to checkpoint and optimize")
	flags.BoolVar(&f.Fsck, "fsck", false, "Check object connectivity after repacking (git fsck --connectivity-only)")
	flags.BoolVar(&f.Full, "full", false, "Repack everything into one pack (slower; incremental geometric repack by default)")
	flags.DurationVar(&f.LockTimeout, "lock-timeout", maintenanceapp.DefaultLockTimeout, "How long to wait for in-flight writers")
	return cmd
}

// objectStatsOutput is the object counts of a repository in the JSON of
// maintenance run (before and after) and of doctor.
//
// Invariants: converted from domain.ObjectStats, whose fields it has
// in their order.
type objectStatsOutput struct {
	LooseObjects int64 `json:"loose_objects"`
	LooseBytes   int64 `json:"loose_bytes"`
	Packs        int64 `json:"packs"`
	PackBytes    int64 `json:"pack_bytes"`
	IdxBytes     int64 `json:"idx_bytes"`
	// PendingObjects: loose objects plus objects outside the largest pack.
	PendingObjects int64 `json:"pending_objects"`
}

// maintenanceStepOutput is one step of a maintenance run, its duration in
// whole milliseconds.
type maintenanceStepOutput struct {
	Name       string `json:"name"`
	Status     string `json:"status"`
	Detail     string `json:"detail,omitempty"`
	DurationMS int64  `json:"duration_ms"`
}

// maintenanceFsckOutput is the connectivity check of a maintenance run.
//
// Invariants: converted from maintenanceapp.FsckReport, whose fields it has
// in their order.
type maintenanceFsckOutput struct {
	OK     bool   `json:"ok"`
	Output string `json:"output,omitempty"`
}

// maintenanceSQLiteOutput is the sidecar step of a maintenance run.
//
// Invariants: converted from maintenanceapp.SidecarReport, whose fields it
// has in their order.
type maintenanceSQLiteOutput struct {
	Path               string `json:"path"`
	Skipped            bool   `json:"skipped"`
	Reason             string `json:"reason,omitempty"`
	Busy               int64  `json:"busy"`
	LogFrames          int64  `json:"log_frames"`
	CheckpointedFrames int64  `json:"checkpointed_frames"`
	Optimized          bool   `json:"optimized"`
}

// maintenanceRunOutput is the JSON of `maintenance run`: the outcome, the
// times in UTC, the object counts before and after, and every step.
//
// Invariants: Steps is never nil; Fsck is absent without --fsck and SQLite
// without --db (or when the run failed before them).
type maintenanceRunOutput struct {
	Status     string                   `json:"status"`
	Repo       string                   `json:"repo"`
	Strategy   string                   `json:"strategy"`
	StartedAt  time.Time                `json:"started_at"`
	FinishedAt time.Time                `json:"finished_at"`
	DurationMS int64                    `json:"duration_ms"`
	Before     objectStatsOutput        `json:"before"`
	After      objectStatsOutput        `json:"after"`
	Steps      []maintenanceStepOutput  `json:"steps"`
	Fsck       *maintenanceFsckOutput   `json:"fsck,omitempty"`
	SQLite     *maintenanceSQLiteOutput `json:"sqlite,omitempty"`

	// OrphanPacksRemoved counts the pack files and indexes left without
	// their counterpart that the repack step deleted.
	OrphanPacksRemoved int `json:"orphan_packs_removed"`
}

// toMaintenanceRunOutput returns the JSON form of result.
//
// Concurrency: pure; safe from any goroutine.
//
// Time: O(s) | Space: O(s), where s is the number of steps.
func toMaintenanceRunOutput(result maintenanceapp.RunResult) maintenanceRunOutput {
	payload := maintenanceRunOutput{
		Status:     result.Status,
		Repo:       result.RepoPath,
		Strategy:   result.Strategy,
		StartedAt:  result.StartedAt.UTC(),
		FinishedAt: result.FinishedAt.UTC(),
		DurationMS: result.Duration().Milliseconds(),
		Before:     objectStatsOutput(result.Before),
		After:      objectStatsOutput(result.After),
		Steps:      make([]maintenanceStepOutput, len(result.Steps)),

		OrphanPacksRemoved: result.OrphanPacksRemoved,
	}
	for i, step := range result.Steps {
		payload.Steps[i] = maintenanceStepOutput{Name: step.Name, Status: step.Status, Detail: step.Detail, DurationMS: step.Duration.Milliseconds()}
	}
	if result.Fsck != nil {
		fsck := maintenanceFsckOutput(*result.Fsck)
		payload.Fsck = &fsck
	}
	if result.Sidecar != nil {
		sqlite := maintenanceSQLiteOutput(*result.Sidecar)
		payload.SQLite = &sqlite
	}
	return payload
}

// writeMaintenanceRunResult prints the outcome of a maintenance run on the
// stdout of cmd: maintenanceRunOutput with asJSON, else a status line, the
// loose objects and packs before and after, and one line per step, its
// status styled (ok, skipped dim, failed as an error) and its detail.
//
// Errors: the writer's; no line is written after the first error.
// Concurrency: see RootOptions.
//
// Time: O(s) | Space: O(s) with asJSON, O(1) without, where s is the number
// of steps.
func writeMaintenanceRunResult(cmd *cobra.Command, result maintenanceapp.RunResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		return writeJSON(out, toMaintenanceRunOutput(result))
	}

	ui := newRenderer(out, false)
	status := ui.ok(result.Status)
	if result.Status != domain.MaintenanceOK {
		status = ui.err(result.Status)
	}
	if _, err := fmt.Fprintf(out, "%s %s (%s) in %s\n", ui.key("Maintenance"), status, result.Strategy,
		result.Duration().Round(time.Millisecond)); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(out, "Loose objects: %d -> %d (%s -> %s)\n", result.Before.LooseObjects, result.After.LooseObjects,
		humanBytes(result.Before.LooseBytes), humanBytes(result.After.LooseBytes)); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(out, "Packs: %d -> %d (pack indexes %s -> %s)\n", result.Before.Packs, result.After.Packs,
		humanBytes(result.Before.IdxBytes), humanBytes(result.After.IdxBytes)); err != nil {
		return err
	}
	for _, step := range result.Steps {
		var stepStatus string
		switch step.Status {
		case maintenanceapp.StepSkipped:
			stepStatus = ui.dim(step.Status)
		case maintenanceapp.StepFailed:
			stepStatus = ui.err(step.Status)
		default:
			stepStatus = ui.ok(step.Status)
		}
		line := fmt.Sprintf("  %-14s %-8s %s", step.Name, stepStatus, step.Duration.Round(time.Millisecond))
		if step.Detail != "" {
			line += "  " + step.Detail
		}
		if _, err := fmt.Fprintln(out, line); err != nil {
			return err
		}
	}
	return nil
}

package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/sqlitemaint"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
	"github.com/spf13/cobra"
)

func init() {
	registerCommand("maintenance", newMaintenanceRunCmd)
}

// newMaintenanceRunService builds the maintenance run on the maintainer of
// git, the runtime of the process it runs in.
func newMaintenanceRunService(git *gitrepo.Runtime) *maintenanceapp.RunService {
	return maintenanceapp.NewRunService(git.NewMaintainer(), sqlitemaint.New(), platform.RealClock{})
}

func newMaintenanceRunCmd(opts *RootOptions) *cobra.Command {
	var dbPath string
	var fsck bool
	var full bool
	var lockTimeout time.Duration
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
		PersistentPreRunE: preRunWithoutManifest(opts),
		RunE: func(cmd *cobra.Command, _ []string) error {
			service := newMaintenanceRunService(opts.process().git)
			var result maintenanceapp.RunResult
			spin := spinnerEnabled(cmd.ErrOrStderr(), opts.JSONOutput)
			label := newRenderer(cmd.ErrOrStderr(), opts.JSONOutput).accent("Running maintenance")
			err := withSpinner(cmd.Context(), cmd.ErrOrStderr(), spin, label, func() error {
				var err error
				result, err = service.Run(cmd.Context(), opts.RepoPath, maintenanceapp.RunOptions{
					Full:        full,
					Fsck:        fsck,
					DBPath:      dbPath,
					LockTimeout: lockTimeout,
				})
				return err
			})
			if errors.Is(err, maintenanceapp.ErrFsckFailed) {
				// The result explains what fsck found; the exit code flags it
				// like other integrity failures.
				if writeErr := writeMaintenanceRunResult(cmd, result, opts.JSONOutput); writeErr != nil {
					return writeErr
				}
				return ExitError{Code: ExitConflict, Kind: KindConflict, Err: err}
			}
			if err != nil {
				return err
			}
			return writeMaintenanceRunResult(cmd, result, opts.JSONOutput)
		},
	}
	cmd.Flags().StringVar(&dbPath, "db", "", "Path to the SQLite index sidecar to checkpoint and optimize")
	cmd.Flags().BoolVar(&fsck, "fsck", false, "Check object connectivity after repacking (git fsck --connectivity-only)")
	cmd.Flags().BoolVar(&full, "full", false, "Repack everything into one pack (slower; incremental geometric repack by default)")
	cmd.Flags().DurationVar(&lockTimeout, "lock-timeout", maintenanceapp.DefaultLockTimeout, "How long to wait for in-flight writers")
	return cmd
}

type objectStatsOutput struct {
	LooseObjects int64 `json:"loose_objects"`
	LooseBytes   int64 `json:"loose_bytes"`
	Packs        int64 `json:"packs"`
	PackBytes    int64 `json:"pack_bytes"`
	IdxBytes     int64 `json:"idx_bytes"`
	// PendingObjects: loose objects plus objects outside the largest pack.
	PendingObjects int64 `json:"pending_objects"`
}

type maintenanceStepOutput struct {
	Name       string `json:"name"`
	Status     string `json:"status"`
	Detail     string `json:"detail,omitempty"`
	DurationMS int64  `json:"duration_ms"`
}

type maintenanceFsckOutput struct {
	OK     bool   `json:"ok"`
	Output string `json:"output,omitempty"`
}

type maintenanceSQLiteOutput struct {
	Path               string `json:"path"`
	Skipped            bool   `json:"skipped"`
	Reason             string `json:"reason,omitempty"`
	Busy               int64  `json:"busy"`
	LogFrames          int64  `json:"log_frames"`
	CheckpointedFrames int64  `json:"checkpointed_frames"`
	Optimized          bool   `json:"optimized"`
}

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

func toObjectStatsOutput(stats maintenanceapp.ObjectStats) objectStatsOutput {
	return objectStatsOutput{
		LooseObjects:   stats.LooseObjects,
		LooseBytes:     stats.LooseBytes,
		Packs:          stats.Packs,
		PackBytes:      stats.PackBytes,
		IdxBytes:       stats.IdxBytes,
		PendingObjects: stats.PendingObjects,
	}
}

func toMaintenanceRunOutput(result maintenanceapp.RunResult) maintenanceRunOutput {
	payload := maintenanceRunOutput{
		Status:     result.Status,
		Repo:       result.RepoPath,
		Strategy:   result.Strategy,
		StartedAt:  result.StartedAt.UTC(),
		FinishedAt: result.FinishedAt.UTC(),
		DurationMS: result.Duration().Milliseconds(),
		Before:     toObjectStatsOutput(result.Before),
		After:      toObjectStatsOutput(result.After),
		Steps:      make([]maintenanceStepOutput, 0, len(result.Steps)),

		OrphanPacksRemoved: result.OrphanPacksRemoved,
	}
	for _, step := range result.Steps {
		payload.Steps = append(payload.Steps, maintenanceStepOutput{
			Name:       step.Name,
			Status:     step.Status,
			Detail:     step.Detail,
			DurationMS: step.Duration.Milliseconds(),
		})
	}
	if result.Fsck != nil {
		payload.Fsck = &maintenanceFsckOutput{OK: result.Fsck.OK, Output: result.Fsck.Output}
	}
	if result.Sidecar != nil {
		payload.SQLite = &maintenanceSQLiteOutput{
			Path:               result.Sidecar.Path,
			Skipped:            result.Sidecar.Skipped,
			Reason:             result.Sidecar.Reason,
			Busy:               result.Sidecar.Busy,
			LogFrames:          result.Sidecar.LogFrames,
			CheckpointedFrames: result.Sidecar.CheckpointedFrames,
			Optimized:          result.Sidecar.Optimized,
		}
	}
	return payload
}

func writeMaintenanceRunResult(cmd *cobra.Command, result maintenanceapp.RunResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		return encoder.Encode(toMaintenanceRunOutput(result))
	}

	ui := newRenderer(out, asJSON)
	status := ui.ok(result.Status)
	if result.Status != maintenanceapp.RunOK {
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
		stepStatus := ui.ok(step.Status)
		switch step.Status {
		case maintenanceapp.StepSkipped:
			stepStatus = ui.dim(step.Status)
		case maintenanceapp.StepFailed:
			stepStatus = ui.err(step.Status)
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

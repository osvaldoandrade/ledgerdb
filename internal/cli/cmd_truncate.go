package cli

import (
	"context"
	"strconv"

	truncateapp "github.com/osvaldoandrade/ledgerdb/internal/app/truncate"
	"github.com/spf13/cobra"
)

// Truncater is what `truncate` calls on its use case, which is bound to the
// repository of the invocation. truncateapp.Service implements it.
type Truncater interface {
	// Truncate plans the truncation of the streams opts selects and, unless
	// in a dry run, records the plan.
	Truncate(ctx context.Context, opts truncateapp.TruncateOptions) (truncateapp.TruncateResult, error)
}

// newTruncateCmd builds `truncate`, which plans the truncation of the
// history older than --before and, with --yes, records the plan on two new
// branches (truncateapp.Service.Truncate), behind the spinner, and prints
// it (writeTruncateResult). No data is removed and main never moves.
//
// Errors: truncateapp.ErrTruncateThresholdRequired without --before and
// truncateapp.ErrTruncateConfirmation without --yes outside --dry-run,
// before the repository is read; truncateapp.ErrInvalidThreshold, wrapped,
// for a --before that does not parse or an invalid --collection; all exit 2.
// The store's and the executor's errors, exit 1.
// Concurrency: see RootOptions.
// Why the flags write into truncateapp.TruncateOptions: they are its fields.
//
// Time: O(p) | Space: O(p) for the command, where p is the number of streams
// in the plan, plus the planning.
func newTruncateCmd(opts *RootOptions) *cobra.Command {
	var f truncateapp.TruncateOptions
	cmd := &cobra.Command{
		Use:   "truncate",
		Short: "Record a history-truncation plan (no data is removed)",
		Long: `Plan the truncation of history older than a threshold and record the plan.

Truncate does NOT remove data or rewrite history. With --yes it creates two
branches and leaves main untouched:

  ledgerdb-backup-pretruncate-<utc>  safety branch at main's current tip
  ledgerdb-truncated-<utc>           a commit on top of main (same tree) whose
                                     message records the plan

"dropped_tx" counts the transactions a future history compaction would drop;
today every transaction stays in the repository. Use --dry-run to preview the
plan without recording anything.`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			service := opts.deps.Recovery.TruncateService(opts.Config)
			label := "Recording truncate plan"
			if f.DryRun {
				label = "Planning truncate"
			}
			var result truncateapp.TruncateResult
			err := spin(cmd, opts.JSONOutput, renderer.accent, label, func() (err error) {
				result, err = service.Truncate(cmd.Context(), f)
				return err
			})
			if err != nil {
				return err
			}
			return writeTruncateResult(cmd, result, opts.JSONOutput)
		},
	}
	flags := cmd.Flags()
	flags.StringVar(&f.Before, "before", "", "Threshold: ISO-8601 timestamp, tx_id, or Unix time (seconds, ms, µs or ns, inferred from magnitude)")
	flags.StringVar(&f.Collection, "collection", "", "Limit the plan to a single collection")
	flags.BoolVar(&f.DryRun, "dry-run", false, "Report the plan without recording anything")
	flags.BoolVar(&f.Yes, "yes", false, "Confirm recording the plan and safety branches (required outside --dry-run; no data is removed)")
	return cmd
}

// truncateStreamOutput is one stream of a truncation plan in its JSON.
//
// Invariants: converted from truncateapp.TruncateStreamPlan, whose fields it
// has in their order.
type truncateStreamOutput struct {
	StreamPath  string `json:"stream_path"`
	KeptTx      int    `json:"kept_tx"`
	DroppedTx   int    `json:"dropped_tx"`
	NewBaseHash string `json:"new_base_hash,omitempty"`
}

// truncatePlanOutput is a truncation plan in its JSON: the threshold, a time
// in Unix nanoseconds or a transaction id, the collection it is limited to
// and the streams that would drop transactions.
//
// Invariants: Streams is never nil, so an empty plan prints [].
type truncatePlanOutput struct {
	ThresholdTimestamp int64                  `json:"threshold_timestamp,omitempty"`
	ThresholdTxID      string                 `json:"threshold_tx_id,omitempty"`
	Collection         string                 `json:"collection,omitempty"`
	Streams            []truncateStreamOutput `json:"streams"`
}

// truncateExecutionOutput is where a plan was recorded, in the JSON of
// `truncate --yes`.
//
// Invariants: converted from truncateapp.TruncateExecution, whose fields it
// has in their order.
type truncateExecutionOutput struct {
	BackupBranch string `json:"backup_branch"`
	NewBranch    string `json:"new_branch"`
	PlanCommit   string `json:"plan_commit,omitempty"`
}

// truncateOutput is the JSON of `truncate`.
type truncateOutput struct {
	DryRun bool `json:"dry_run"`
	// Status states plainly what happened; DataRemoved is always false
	// because truncate only records a plan.
	Status      string                   `json:"status"`
	DataRemoved bool                     `json:"data_removed"`
	Plan        truncatePlanOutput       `json:"plan"`
	Execution   *truncateExecutionOutput `json:"execution,omitempty"`
}

// The statuses of a truncate, in its JSON and its text output: both say that
// no data was removed, so a reader of either cannot mistake a plan for a
// deletion.
const (
	truncateStatusDryRun   = "dry run (nothing recorded, no data removed)"
	truncateStatusRecorded = "plan recorded (no data removed)"
)

// truncateStatus returns the status of result: truncateStatusDryRun for a
// dry run, else truncateStatusRecorded.
//
// Concurrency: pure; safe from any goroutine.
func truncateStatus(result truncateapp.TruncateResult) string {
	if result.DryRun {
		return truncateStatusDryRun
	}
	return truncateStatusRecorded
}

// writeTruncateResult prints a truncation plan on the stdout of cmd:
// truncateOutput with asJSON, else the number of streams, the transactions
// kept and those a compaction would drop, the status and, when the plan was
// recorded, its branches and commit.
//
// Errors: the writer's.
// Concurrency: see RootOptions.
//
// Time: O(p) | Space: O(p) with asJSON, O(1) without, where p is the number
// of streams in the plan.
func writeTruncateResult(cmd *cobra.Command, result truncateapp.TruncateResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	plan := result.Plan
	if asJSON {
		streams := make([]truncateStreamOutput, len(plan.Streams))
		for i, s := range plan.Streams {
			streams[i] = truncateStreamOutput(s)
		}
		payload := truncateOutput{
			DryRun: result.DryRun,
			Status: truncateStatus(result),
			Plan: truncatePlanOutput{
				ThresholdTimestamp: plan.ThresholdTimestamp,
				ThresholdTxID:      plan.ThresholdTxID,
				Collection:         plan.Collection,
				Streams:            streams,
			},
		}
		if result.Execution != nil {
			execution := truncateExecutionOutput(*result.Execution)
			payload.Execution = &execution
		}
		return writeJSON(out, payload)
	}

	ui := newRenderer(out, false)
	kept, dropped := 0, 0
	for _, s := range plan.Streams {
		kept += s.KeptTx
		dropped += s.DroppedTx
	}
	rows := make([][2]string, 0, 7)
	rows = append(rows,
		[2]string{"Streams", strconv.Itoa(len(plan.Streams))},
		[2]string{"Kept Tx", strconv.Itoa(kept)},
		[2]string{"Would Drop Tx", strconv.Itoa(dropped)},
		[2]string{"Status", ui.warn(truncateStatus(result))})
	if exec := result.Execution; exec != nil {
		rows = append(rows, [2]string{"Backup Branch", exec.BackupBranch}, [2]string{"Plan Branch", exec.NewBranch})
		if exec.PlanCommit != "" {
			rows = append(rows, [2]string{"Plan Commit", exec.PlanCommit})
		}
	}
	return writeRows(out, ui, rows)
}

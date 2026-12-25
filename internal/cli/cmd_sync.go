package cli

import (
	"fmt"
	"strconv"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/spf13/cobra"
)

// newSyncCmd builds `sync`, which fetches origin's main, integrates it and
// pushes local commits (Remote.Sync) behind the spinner, resolving the
// documents changed on both sides as --on-conflict says, and prints the
// outcome (writeSyncResult).
//
// Errors: an error wrapping domain.ErrInvalidConflictPolicy for an
// --on-conflict that does not exist, exit 2, before the repository is
// touched; domain.ErrSyncConflict (a *domain.SyncConflictError with the
// documents, in the error JSON's details) under the policy fail, exit 4;
// domain.ErrRemoteChanged when origin kept moving, exit 4 and retryable;
// the transport's errors, exit 1.
// Concurrency: see RootOptions.
// Why it draws its own spinner: its label is dim, like those of the
// automatic sync around writes, where spin draws accent labels.
//
// Time: O(c) | Space: O(c) for the command, where c is the number of
// conflicting documents, plus the sync.
func newSyncCmd(opts *RootOptions) *cobra.Command {
	var onConflict string
	cmd := &cobra.Command{
		Use:   "sync",
		Short: "Integrate origin's main and publish local commits without discarding any",
		Long: `Fetch origin's main, integrate it and push local commits.

Local main only fast-forwards, or, when both sides have new commits, the local
commits are replayed on top of origin's main with their transaction bytes
unchanged. A document changed on both sides is a conflict:

  fail    stop and leave local main untouched (default)
  theirs  keep origin's version of each conflicting document
  ours    write the local version on top of origin's version

Before any resolution the local tip is saved under refs/ledgerdb/conflicts/,
so local commits are never lost.`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			policy, err := domain.ParseConflictPolicy(onConflict)
			if err != nil {
				return err
			}
			stderr := cmd.ErrOrStderr()
			spinning := spinnerEnabled(stderr, opts.JSONOutput)
			label := newRenderer(stderr, opts.JSONOutput).dim("Syncing origin")
			var result domain.SyncResult
			err = withSpinner(cmd.Context(), stderr, spinning, label, func() (err error) {
				result, err = opts.deps.Remote.Sync(cmd.Context(), opts.Config, opts.RepoPath, domain.SyncOptions{OnConflict: policy})
				return err
			})
			if err != nil {
				return err
			}
			return writeSyncResult(cmd, result, policy, opts.JSONOutput)
		},
	}
	cmd.Flags().StringVar(&onConflict, "on-conflict", string(domain.ConflictFail), "Documents changed locally and remotely: fail, theirs or ours")
	return cmd
}

// syncOutput is the JSON of `sync`: what the synchronisation did, the policy
// it ran with, and the documents it resolved.
//
// Invariants: Conflicts is never nil, so it prints [] when empty; the heads
// are absent when the branch did not exist.
type syncOutput struct {
	Remote          bool                 `json:"remote"`
	Fetched         bool                 `json:"fetched"`
	LocalHeadBefore string               `json:"local_head_before,omitempty"`
	LocalHead       string               `json:"local_head,omitempty"`
	RemoteHead      string               `json:"remote_head,omitempty"`
	FastForwarded   bool                 `json:"fast_forwarded"`
	Replayed        int                  `json:"replayed"`
	Pushed          bool                 `json:"pushed"`
	Attempts        int                  `json:"attempts"`
	OnConflict      string               `json:"on_conflict"`
	Resolution      string               `json:"resolution,omitempty"`
	Conflicts       []syncConflictOutput `json:"conflicts"`
	ConflictsRef    string               `json:"conflicts_ref,omitempty"`
}

// writeSyncResult prints the outcome of a sync run with policy on the stdout
// of cmd: syncOutput with asJSON; else "(no origin configured)" alone
// without an origin, otherwise one "key: value" line per step and, after
// conflicts were resolved, a summary with the ref that keeps the local
// commits and one line per document.
//
// Errors: the writer's; no line is written after the first error.
// Concurrency: see RootOptions.
//
// Time: O(c) | Space: O(c) with asJSON, O(1) without, where c is the number
// of conflicting documents.
func writeSyncResult(cmd *cobra.Command, result domain.SyncResult, policy domain.ConflictPolicy, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		return writeJSON(out, syncOutput{
			Remote:          result.Remote,
			Fetched:         result.Fetched,
			LocalHeadBefore: result.LocalHeadBefore,
			LocalHead:       result.LocalHead,
			RemoteHead:      result.RemoteHead,
			FastForwarded:   result.FastForwarded,
			Replayed:        result.Replayed,
			Pushed:          result.Pushed,
			Attempts:        result.Attempts,
			OnConflict:      string(policy),
			Resolution:      string(result.Resolution),
			Conflicts:       toSyncConflictOutputs(result.Conflicts),
			ConflictsRef:    result.ConflictsRef,
		})
	}

	ui := newRenderer(out, false)
	if !result.Remote {
		return writeKV(out, ui, "Remote", ui.dim("(no origin configured)"))
	}
	rows := make([][2]string, 0, 7)
	rows = append(rows,
		[2]string{"Remote", "origin"},
		[2]string{"Fetched", strconv.FormatBool(result.Fetched)},
		[2]string{"Fast-forwarded", strconv.FormatBool(result.FastForwarded)},
		[2]string{"Replayed", fmt.Sprintf("%d commit(s)", result.Replayed)},
		[2]string{"Pushed", strconv.FormatBool(result.Pushed)})
	if result.LocalHead != "" {
		rows = append(rows, [2]string{"Head", result.LocalHead})
	}
	if len(result.Conflicts) > 0 {
		summary := fmt.Sprintf("%d resolved with %s (local commits kept at %s)", len(result.Conflicts), result.Resolution, result.ConflictsRef)
		rows = append(rows, [2]string{"Conflicts", ui.warn(summary)})
	}
	if err := writeRows(out, ui, rows); err != nil {
		return err
	}
	for _, conflict := range result.Conflicts {
		if _, err := fmt.Fprintf(out, "  - %s\n", conflict.Label()); err != nil {
			return err
		}
	}
	return nil
}

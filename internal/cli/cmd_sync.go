package cli

import (
	"encoding/json"
	"fmt"

	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/spf13/cobra"
)

func init() {
	registerCommand("", newSyncCmd)
}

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
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			policy, err := gitrepo.ParseConflictPolicy(onConflict)
			if err != nil {
				return err
			}
			store := newGitStore(opts)
			var result gitrepo.SyncResult
			spin := spinnerEnabled(cmd.ErrOrStderr(), opts.JSONOutput)
			label := newRenderer(cmd.ErrOrStderr(), opts.JSONOutput).dim("Syncing origin")
			err = withSpinner(cmd.Context(), cmd.ErrOrStderr(), spin, label, func() error {
				var err error
				result, err = store.Sync(cmd.Context(), opts.RepoPath, gitrepo.SyncOptions{OnConflict: policy})
				return err
			})
			if err != nil {
				return err
			}
			return writeSyncResult(cmd, result, policy, opts.JSONOutput)
		},
	}
	cmd.Flags().StringVar(&onConflict, "on-conflict", string(gitrepo.ConflictFail), "Documents changed locally and remotely: fail, theirs or ours")
	return cmd
}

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

func writeSyncResult(cmd *cobra.Command, result gitrepo.SyncResult, policy gitrepo.ConflictPolicy, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		return encoder.Encode(syncOutput{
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
	lines := [][2]string{
		{"Remote", "origin"},
		{"Fetched", fmt.Sprintf("%t", result.Fetched)},
		{"Fast-forwarded", fmt.Sprintf("%t", result.FastForwarded)},
		{"Replayed", fmt.Sprintf("%d commit(s)", result.Replayed)},
		{"Pushed", fmt.Sprintf("%t", result.Pushed)},
	}
	if result.LocalHead != "" {
		lines = append(lines, [2]string{"Head", result.LocalHead})
	}
	for _, line := range lines {
		if err := writeKV(out, ui, line[0], line[1]); err != nil {
			return err
		}
	}
	if len(result.Conflicts) == 0 {
		return nil
	}
	summary := fmt.Sprintf("%d resolved with %s (local commits kept at %s)", len(result.Conflicts), result.Resolution, result.ConflictsRef)
	if err := writeKV(out, ui, "Conflicts", ui.warn(summary)); err != nil {
		return err
	}
	for _, conflict := range result.Conflicts {
		if _, err := fmt.Fprintf(out, "  - %s\n", conflict.Label()); err != nil {
			return err
		}
	}
	return nil
}

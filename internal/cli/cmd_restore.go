package cli

import (
	"encoding/json"
	"fmt"

	drapp "github.com/osvaldoandrade/ledgerdb/internal/app/dr"
	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/backupfile"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
	"github.com/spf13/cobra"
)

func newRestoreCmd(opts *RootOptions) *cobra.Command {
	var input string
	var target string
	var skipVerify bool
	cmd := &cobra.Command{
		Use:   "restore",
		Short: "Restore a repository from a sealed tar.gz backup",
		Long: `Restore a repository from a backup archive (format v1 or v2).

Every hash recorded in the archive is checked before anything is written. The
git data, db.yaml, collections/ and migrations/ are restored into an empty or
new --target directory and "integrity verify --deep" runs on the result unless
--skip-verify is given; on any failure the target is cleaned up again.

The SQLite sidecar is never restored, even when the archive contains one:
rebuild it with "ledgerdb index sync --repo <target> --db <path>".`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			store := newGitStore(opts)
			verifier := integrityapp.NewVerifyService(store, store, txv3.Decoder{}, hash.SHA256{}, jsonpatch.Patcher{})
			service := drapp.NewRestoreService(store, verifier, backupfile.Files{}, platform.RealClock{})

			if skipVerify {
				_, _ = fmt.Fprintln(cmd.ErrOrStderr(), "warning: --skip-verify disables post-restore integrity verification")
			}

			var result drapp.RestoreResult
			spin := spinnerEnabled(cmd.ErrOrStderr(), opts.JSONOutput)
			label := newRenderer(cmd.ErrOrStderr(), opts.JSONOutput).accent("Restoring backup")
			err := withSpinner(cmd.Context(), cmd.ErrOrStderr(), spin, label, func() error {
				var err error
				result, err = service.Restore(cmd.Context(), drapp.RestoreOptions{
					InputPath:  input,
					TargetPath: target,
					SkipVerify: skipVerify,
				})
				return err
			})
			if err != nil {
				return err
			}
			return writeRestoreResult(cmd, result, opts.JSONOutput)
		},
	}
	cmd.Flags().StringVarP(&input, "input", "i", "", "Backup tarball path")
	cmd.Flags().StringVar(&target, "target", "", "Target directory (default: ./restored-<utc>)")
	cmd.Flags().BoolVar(&skipVerify, "skip-verify", false, "Skip post-restore integrity verification (not recommended)")
	if err := cmd.MarkFlagRequired("input"); err != nil {
		return cmd
	}
	return cmd
}

type restoreOutput struct {
	TargetPath       string `json:"target_path"`
	BundleHash       string `json:"bundle_hash"`
	Streams          int    `json:"streams"`
	IntegrityValid   int    `json:"integrity_valid"`
	IntegritySkipped bool   `json:"integrity_skipped"`
	FormatVersion    int    `json:"format_version"`
	VerifiedFiles    int    `json:"verified_files"`
	// RestoredFiles is always an array; it is empty when the archive held
	// no repository files.
	RestoredFiles []string `json:"restored_files"`
	// SidecarRestored is always false: the index is rebuilt, never restored.
	SidecarRestored bool     `json:"sidecar_restored"`
	SidecarInBackup bool     `json:"sidecar_in_backup"`
	Notes           []string `json:"notes"`
}

func restoreNotes(result drapp.RestoreResult) []string {
	rebuild := fmt.Sprintf("ledgerdb index sync --repo %s --db <path>", result.TargetPath)
	note := "SQLite sidecar not restored (it is rebuildable): run " + rebuild
	if result.SidecarInBackup {
		note = "the archive contains a SQLite sidecar, which is never restored (it is rebuildable): run " + rebuild
	}
	notes := []string{note}
	if result.FormatVersion == drapp.BackupFormatV1 {
		notes = append(notes, "format v1 archive: only the bundle is hash-protected, and v1 backups did not include collections/ or migrations/")
	}
	return notes
}

func writeRestoreResult(cmd *cobra.Command, result drapp.RestoreResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		payload := restoreOutput{
			TargetPath:       result.TargetPath,
			BundleHash:       result.BundleHash,
			Streams:          result.Streams,
			IntegrityValid:   result.IntegrityValid,
			IntegritySkipped: result.IntegritySkipped,
			FormatVersion:    result.FormatVersion,
			VerifiedFiles:    result.VerifiedFiles,
			RestoredFiles:    append([]string{}, result.RestoredFiles...),
			SidecarInBackup:  result.SidecarInBackup,
			Notes:            restoreNotes(result),
		}
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		return encoder.Encode(payload)
	}

	ui := newRenderer(out, asJSON)
	integrity := fmt.Sprintf("%d/%d valid", result.IntegrityValid, result.Streams)
	if result.IntegritySkipped {
		integrity = ui.warn("skipped")
	}
	rows := [][2]string{
		{"Target", result.TargetPath},
		{"Bundle Hash", result.BundleHash},
		{"Format", fmt.Sprintf("v%d (%d files hashed)", result.FormatVersion, result.VerifiedFiles)},
		{"Restored Files", fmt.Sprintf("%d", len(result.RestoredFiles))},
		{"Integrity", integrity},
		{"Sidecar", ui.warn("not restored")},
	}
	if err := writeBackupRows(out, ui, rows); err != nil {
		return err
	}
	for _, note := range restoreNotes(result) {
		if _, err := fmt.Fprintf(out, "%s %s\n", ui.dim("note:"), note); err != nil {
			return err
		}
	}
	return nil
}

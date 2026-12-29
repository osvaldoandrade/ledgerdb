package cli

import (
	"context"
	"fmt"
	"strconv"

	drapp "github.com/osvaldoandrade/ledgerdb/internal/app/dr"
	"github.com/spf13/cobra"
)

// Restorer is what `restore` and `backup verify` call on their use case,
// which works on a target of its own, not on the repository of the
// invocation: `restore` calls Restore and `backup verify` calls
// VerifyBackup. drapp.RestoreService implements it.
type Restorer interface {
	// Restore restores the archive of opts into its target and verifies the
	// result, unless opts skips the verify.
	Restore(ctx context.Context, opts drapp.RestoreOptions) (drapp.RestoreResult, error)
	// VerifyBackup restores the archive at inputPath into a temporary
	// directory, verifies it and removes it. Its result is meaningful also
	// with an error that wraps drapp.ErrIntegrityFailed.
	VerifyBackup(ctx context.Context, inputPath string) (drapp.BackupVerifyResult, error)
}

// newRestoreCmd builds `restore`, which restores a repository from a backup
// archive into --target (drapp.RestoreService.Restore) behind the spinner
// and prints what it restored (writeRestoreResult).
//
// Guarantees: with --skip-verify a warning goes to stderr before anything
// else.
// Errors: a usage error (exit 2) without --input; drapp.ErrInvalidBackup for
// an archive that fails a check, exit 2, before the target is touched;
// drapp.ErrIntegrityFailed when the restored repository fails the deep
// verify, exit 4; the other errors of the restore, exit 1. On a failure
// after the checks the restore removes what it created.
// Concurrency: see RootOptions.
// Why it has a pre-run of its own (configure, which neither resolves --repo
// nor loads a manifest): it creates the repository, at --target.
// Why the flags write into drapp.RestoreOptions: they are its fields.
//
// Time: O(f) | Space: O(f) for the command, where f is the number of files
// restored, plus the restore.
func newRestoreCmd(opts *RootOptions) *cobra.Command {
	var f drapp.RestoreOptions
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
		Args:              noArgs,
		PersistentPreRunE: opts.configure,
		RunE: func(cmd *cobra.Command, _ []string) error {
			service := opts.deps.Recovery.RestoreService(opts.Config)
			if f.SkipVerify {
				_, _ = fmt.Fprintln(cmd.ErrOrStderr(), "warning: --skip-verify disables post-restore integrity verification")
			}
			var result drapp.RestoreResult
			err := spin(cmd, opts.JSONOutput, renderer.accent, "Restoring backup", func() (err error) {
				result, err = service.Restore(cmd.Context(), f)
				return err
			})
			if err != nil {
				return err
			}
			return writeRestoreResult(cmd, result, opts.JSONOutput)
		},
	}
	flags := cmd.Flags()
	flags.StringVarP(&f.InputPath, "input", "i", "", "Backup tarball path")
	flags.StringVar(&f.TargetPath, "target", "", "Target directory (default: ./restored-<utc>)")
	flags.BoolVar(&f.SkipVerify, "skip-verify", false, "Skip post-restore integrity verification (not recommended)")
	// It fails only for a flag that does not exist.
	_ = cmd.MarkFlagRequired("input")
	return cmd
}

// restoreOutput is the JSON of `restore`: where the repository is, what was
// checked, restored and verified, and the notes on what remains to do.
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

// restoreNotes returns what remains to do after a restore: always rebuilding
// the sidecar, worded for an archive with or without one, and for a format
// v1 archive what it did not protect or include.
//
// Concurrency: pure; safe from any goroutine.
//
// Time: O(p) | Space: O(p), where p is the length of the target path.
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

// writeRestoreResult prints the outcome of a restore on the stdout of cmd:
// restoreOutput with asJSON, else one "key: value" line per fact, then one
// "note:" line per note (restoreNotes).
//
// Errors: the writer's; no line is written after the first error.
// Concurrency: see RootOptions.
//
// Time: O(p) | Space: O(p), where p is the length of the target path; the
// JSON also lists the f restored files, in O(f).
func writeRestoreResult(cmd *cobra.Command, result drapp.RestoreResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		return writeJSON(out, restoreOutput{
			TargetPath:       result.TargetPath,
			BundleHash:       result.BundleHash,
			Streams:          result.Streams,
			IntegrityValid:   result.IntegrityValid,
			IntegritySkipped: result.IntegritySkipped,
			FormatVersion:    result.FormatVersion,
			VerifiedFiles:    result.VerifiedFiles,
			RestoredFiles:    orEmpty(result.RestoredFiles),
			SidecarInBackup:  result.SidecarInBackup,
			Notes:            restoreNotes(result),
		})
	}

	ui := newRenderer(out, false)
	integrity := fmt.Sprintf("%d/%d valid", result.IntegrityValid, result.Streams)
	if result.IntegritySkipped {
		integrity = ui.warn("skipped")
	}
	err := writeRows(out, ui, [][2]string{
		{"Target", result.TargetPath},
		{"Bundle Hash", result.BundleHash},
		{"Format", fmt.Sprintf("v%d (%d files hashed)", result.FormatVersion, result.VerifiedFiles)},
		{"Restored Files", strconv.Itoa(len(result.RestoredFiles))},
		{"Integrity", integrity},
		{"Sidecar", ui.warn("not restored")},
	})
	if err != nil {
		return err
	}
	for _, note := range restoreNotes(result) {
		if _, err := fmt.Fprintf(out, "%s %s\n", ui.dim("note:"), note); err != nil {
			return err
		}
	}
	return nil
}

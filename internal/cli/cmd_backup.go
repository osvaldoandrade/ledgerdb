package cli

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	drapp "github.com/osvaldoandrade/ledgerdb/internal/app/dr"
	"github.com/spf13/cobra"
)

// Backuper is what `backup` calls on its use case, which is bound to the
// repository of the invocation. drapp.BackupService implements it.
type Backuper interface {
	// Backup writes a sealed archive of the repository as opts says.
	Backup(ctx context.Context, opts drapp.BackupOptions) (drapp.BackupResult, error)
}

// newBackupCmd builds `backup`, which writes a sealed archive of the
// repository (drapp.BackupService.Backup) behind the spinner and prints what
// it holds (writeBackupResult).
//
// Errors: a usage error (exit 2) for one of --include-sidecar and
// --sidecar-path without the other; those of the backup, exit 1 unless a
// sentinel of errorClasses names them (drapp.ErrSidecarPathRequired,
// exit 2). A failed backup leaves no partial archive.
// Concurrency: see RootOptions.
//
// Time: O(1) | Space: O(1) for the command, plus the backup.
func newBackupCmd(opts *RootOptions) *cobra.Command {
	var f drapp.BackupOptions
	cmd := &cobra.Command{
		Use:   "backup",
		Short: "Create a sealed tar.gz backup of the repository",
		Long: `Create a sealed tar.gz backup of the repository.

The archive holds a git bundle of every ref, db.yaml, collections/ and
migrations/, and backup.json, which records the sha256 of every archived file.
It is written to a temporary file next to the destination, fsynced and only
then renamed into place, so a failed backup never leaves a partial archive
behind or replaces a previous one.

--include-sidecar adds a consistent snapshot (SQLite VACUUM INTO) of the index
at --sidecar-path, taken safely while the index is in use. Restore never
restores it: the index is rebuilt with "ledgerdb index sync".

Check an archive with "ledgerdb backup verify <file>".`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			service := opts.deps.Recovery.BackupService(opts.Config)
			var result drapp.BackupResult
			err := spin(cmd, opts.JSONOutput, renderer.accent, "Creating backup", func() (err error) {
				result, err = service.Backup(cmd.Context(), f)
				return err
			})
			if err != nil {
				return err
			}
			return writeBackupResult(cmd, result, opts.JSONOutput)
		},
	}
	cmd.Flags().StringVarP(&f.OutputPath, "output", "o", "", "Output tarball path (defaults to ledgerdb-backup-<utc>.tar.gz)")
	cmd.Flags().BoolVar(&f.IncludeSidecar, "include-sidecar", false, "Include a consistent snapshot of the SQLite sidecar (off by default; it is rebuildable)")
	cmd.Flags().StringVar(&f.SidecarPath, "sidecar-path", "", "Path to the SQLite sidecar to snapshot (requires --include-sidecar)")
	// Either flag alone used to be ignored silently; a backup must contain
	// what was asked for or fail.
	cmd.MarkFlagsRequiredTogether("include-sidecar", "sidecar-path")
	return cmd
}

// backupOutput is the JSON of `backup`: where the archive is, the hash and
// size of its bundle, and what backup.json records.
//
// Invariants: CreatedAt is RFC 3339 with nanoseconds, as backup.json has it.
type backupOutput struct {
	OutputPath      string `json:"output_path"`
	BundleSize      int64  `json:"bundle_size"`
	BundleHash      string `json:"bundle_hash"`
	CreatedAt       string `json:"created_at"`
	IncludesSidecar bool   `json:"includes_sidecar"`
	FormatVersion   int    `json:"format_version"`
	Files           int    `json:"files"`
	LedgerDBVersion string `json:"ledgerdb_version"`
}

// writeBackupResult prints the outcome of a backup on the stdout of cmd:
// backupOutput with asJSON, else one "key: value" line per fact, the time to
// the second.
//
// Errors: the writer's.
// Concurrency: see RootOptions.
//
// Time: O(1) | Space: O(1).
func writeBackupResult(cmd *cobra.Command, result drapp.BackupResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		return writeJSON(out, backupOutput{
			OutputPath:      result.OutputPath,
			BundleSize:      result.BundleSize,
			BundleHash:      result.BundleHash,
			CreatedAt:       result.CreatedAt.Format(time.RFC3339Nano),
			IncludesSidecar: result.IncludesSidecar,
			FormatVersion:   result.FormatVersion,
			Files:           result.Files,
			LedgerDBVersion: result.LedgerDBVersion,
		})
	}
	return writeRows(out, newRenderer(out, false), [][2]string{
		{"Output", result.OutputPath},
		{"Bundle Hash", result.BundleHash},
		{"Bundle Size", strconv.FormatInt(result.BundleSize, 10)},
		{"Format", fmt.Sprintf("v%d (%d files hashed)", result.FormatVersion, result.Files)},
		{"Created At", result.CreatedAt.Format(time.RFC3339)},
		{"Sidecar", strconv.FormatBool(result.IncludesSidecar)},
	})
}

// newBackupVerifyCmd builds `backup verify`, which checks that an archive
// restores (drapp.RestoreService.VerifyBackup) behind the spinner and prints
// the report (writeBackupVerifyResult).
//
// Errors: drapp.ErrInvalidBackup for an archive that does not check out,
// exit 2; drapp.ErrIntegrityFailed when the restored repository fails the
// deep verify, exit 4, after the report is printed; the other errors of the
// verify, exit 1.
// Concurrency: see RootOptions.
// Why its own pre-run: archives live outside any repository, so the command
// must not load db.yaml from --repo as the root's pre-run does; it only
// configures logging.
//
// Time: O(i) | Space: O(i) for the command, where i is the number of issues
// found, plus the verify.
func newBackupVerifyCmd(opts *RootOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "verify <file>",
		Short: "Check a backup: hashes, restore into a temp dir, deep integrity verify",
		Long: `Check that a backup archive can be restored.

Every hash recorded in backup.json is checked, the archive is restored into a
temporary directory, "integrity verify --deep" runs on the result and the
temporary copy is removed. Exits non-zero when the archive is invalid (exit 2)
or the restored repository fails verification (exit 4).`,
		Args: cobra.ExactArgs(1),
		PersistentPreRunE: func(cmd *cobra.Command, _ []string) error {
			return configureLogger(cmd, opts)
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			service := opts.deps.Recovery.RestoreService(opts.Config)
			var result drapp.BackupVerifyResult
			err := spin(cmd, opts.JSONOutput, renderer.accent, "Verifying backup", func() (err error) {
				result, err = service.VerifyBackup(cmd.Context(), args[0])
				return err
			})
			// A restorable archive whose data fails verification still gets
			// its report; the error then sets the exit code.
			if err != nil && !errors.Is(err, drapp.ErrIntegrityFailed) {
				return err
			}
			if writeErr := writeBackupVerifyResult(cmd, result, opts.JSONOutput); writeErr != nil {
				return writeErr
			}
			return err
		},
	}
}

// backupVerifyOutput is the JSON of `backup verify`: whether the archive is
// valid, what backup.json records, what was restored and verified, and the
// issues of the verify.
//
// Invariants: CreatedAt and LedgerDBVersion are absent when backup.json
// lacks them (format v1); Issues is absent when there is none.
type backupVerifyOutput struct {
	InputPath       string        `json:"input_path"`
	Valid           bool          `json:"valid"`
	FormatVersion   int           `json:"format_version"`
	CreatedAt       string        `json:"created_at,omitempty"`
	LedgerDBVersion string        `json:"ledgerdb_version,omitempty"`
	BundleHash      string        `json:"bundle_hash"`
	VerifiedFiles   int           `json:"verified_files"`
	RestoredFiles   int           `json:"restored_files"`
	IncludesSidecar bool          `json:"includes_sidecar"`
	Streams         int           `json:"streams"`
	IntegrityValid  int           `json:"integrity_valid"`
	Issues          []issueOutput `json:"issues,omitempty"`
}

// writeBackupVerifyResult prints the report of a backup verify on the stdout
// of cmd: backupVerifyOutput with asJSON, else one "key: value" line per
// fact, the time and the version only when backup.json has them, then one
// line per issue.
//
// Errors: the writer's.
// Concurrency: see RootOptions.
// Why the issue codes are not styled: the report has always printed them
// plain, unlike integrity verify; renderer{} keeps them so.
//
// Time: O(i) | Space: O(i), where i is the number of issues.
func writeBackupVerifyResult(cmd *cobra.Command, result drapp.BackupVerifyResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	created := ""
	if !result.CreatedAt.IsZero() {
		created = result.CreatedAt.Format(time.RFC3339Nano)
	}
	if asJSON {
		return writeJSON(out, backupVerifyOutput{
			InputPath:       result.InputPath,
			Valid:           result.Valid,
			FormatVersion:   result.FormatVersion,
			CreatedAt:       created,
			LedgerDBVersion: result.LedgerDBVersion,
			BundleHash:      result.BundleHash,
			VerifiedFiles:   result.VerifiedFiles,
			RestoredFiles:   result.RestoredFiles,
			IncludesSidecar: result.IncludesSidecar,
			Streams:         result.Streams,
			IntegrityValid:  result.IntegrityValid,
			Issues:          issueOutputs(result.Issues),
		})
	}

	ui := newRenderer(out, false)
	status := ui.ok("OK")
	if !result.Valid {
		status = ui.err("FAILED")
	}
	rows := make([][2]string, 0, 6)
	rows = append(rows,
		[2]string{"Backup", status + " " + result.InputPath},
		[2]string{"Format", fmt.Sprintf("v%d (%d files hashed)", result.FormatVersion, result.VerifiedFiles)},
		[2]string{"Bundle Hash", result.BundleHash})
	if created != "" {
		rows = append(rows, [2]string{"Created At", created})
	}
	if result.LedgerDBVersion != "" {
		rows = append(rows, [2]string{"Written By", "ledgerdb " + result.LedgerDBVersion})
	}
	rows = append(rows, [2]string{"Integrity", fmt.Sprintf("%d/%d streams valid", result.IntegrityValid, result.Streams)})
	if err := writeRows(out, ui, rows); err != nil {
		return err
	}
	return writeIssues(out, renderer{}, result.Issues)
}

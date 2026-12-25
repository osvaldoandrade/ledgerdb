package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	drapp "github.com/osvaldoandrade/ledgerdb/internal/app/dr"
	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
	"github.com/osvaldoandrade/ledgerdb/internal/buildinfo"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/backupfile"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/sqliteindex"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
	"github.com/spf13/cobra"
)

const backupTimeFormat = "2006-01-02T15:04:05.999999999Z07:00"

func newBackupCmd(opts *RootOptions) *cobra.Command {
	var output string
	var includeSidecar bool
	var sidecarPath string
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
			store := newGitStore(opts)
			service := drapp.NewBackupService(store, drapp.SidecarSnapshotFunc(sqliteindex.SnapshotTo), backupfile.Files{}, platform.RealClock{}, buildinfo.ResolvedVersion())

			var result drapp.BackupResult
			spin := spinnerEnabled(cmd.ErrOrStderr(), opts.JSONOutput)
			label := newRenderer(cmd.ErrOrStderr(), opts.JSONOutput).accent("Creating backup")
			err := withSpinner(cmd.Context(), cmd.ErrOrStderr(), spin, label, func() error {
				var err error
				result, err = service.Backup(cmd.Context(), opts.RepoPath, drapp.BackupOptions{
					OutputPath:     output,
					IncludeSidecar: includeSidecar,
					SidecarPath:    sidecarPath,
				})
				return err
			})
			if err != nil {
				return err
			}
			return writeBackupResult(cmd, result, opts.JSONOutput)
		},
	}
	cmd.Flags().StringVarP(&output, "output", "o", "", "Output tarball path (defaults to ledgerdb-backup-<utc>.tar.gz)")
	cmd.Flags().BoolVar(&includeSidecar, "include-sidecar", false, "Include a consistent snapshot of the SQLite sidecar (off by default; it is rebuildable)")
	cmd.Flags().StringVar(&sidecarPath, "sidecar-path", "", "Path to the SQLite sidecar to snapshot (requires --include-sidecar)")
	// Either flag alone used to be ignored silently; a backup must contain
	// what was asked for or fail.
	cmd.MarkFlagsRequiredTogether("include-sidecar", "sidecar-path")
	cmd.AddCommand(newBackupVerifyCmd(opts))
	return cmd
}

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

func writeBackupResult(cmd *cobra.Command, result drapp.BackupResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		payload := backupOutput{
			OutputPath:      result.OutputPath,
			BundleSize:      result.BundleSize,
			BundleHash:      result.BundleHash,
			CreatedAt:       result.CreatedAt.Format(backupTimeFormat),
			IncludesSidecar: result.IncludesSidecar,
			FormatVersion:   result.FormatVersion,
			Files:           result.Files,
			LedgerDBVersion: result.LedgerDBVersion,
		}
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		return encoder.Encode(payload)
	}

	ui := newRenderer(out, asJSON)
	rows := [][2]string{
		{"Output", result.OutputPath},
		{"Bundle Hash", result.BundleHash},
		{"Bundle Size", fmt.Sprintf("%d", result.BundleSize)},
		{"Format", fmt.Sprintf("v%d (%d files hashed)", result.FormatVersion, result.Files)},
		{"Created At", result.CreatedAt.Format("2006-01-02T15:04:05Z07:00")},
		{"Sidecar", fmt.Sprintf("%t", result.IncludesSidecar)},
	}
	return writeBackupRows(out, ui, rows)
}

func newBackupVerifyCmd(opts *RootOptions) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "verify <file>",
		Short: "Check a backup: hashes, restore into a temp dir, deep integrity verify",
		Long: `Check that a backup archive can be restored.

Every hash recorded in backup.json is checked, the archive is restored into a
temporary directory, "integrity verify --deep" runs on the result and the
temporary copy is removed. Exits non-zero when the archive is invalid (exit 2)
or the restored repository fails verification (exit 4).`,
		Args: cobra.ExactArgs(1),
		// Backups are verified wherever they are stored, usually outside any
		// repository, so this command must not load db.yaml from --repo as
		// the root hook does; it only needs logging configured.
		PersistentPreRunE: func(cmd *cobra.Command, _ []string) error {
			return configureLogger(cmd, opts)
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			store := newGitStore(opts)
			verifier := integrityapp.NewVerifyService(store, store, txv3.Decoder{}, hash.SHA256{}, jsonpatch.Patcher{})
			service := drapp.NewRestoreService(store, verifier, backupfile.Files{}, platform.RealClock{})

			var result drapp.BackupVerifyResult
			spin := spinnerEnabled(cmd.ErrOrStderr(), opts.JSONOutput)
			label := newRenderer(cmd.ErrOrStderr(), opts.JSONOutput).accent("Verifying backup")
			err := withSpinner(cmd.Context(), cmd.ErrOrStderr(), spin, label, func() error {
				var err error
				result, err = service.VerifyBackup(cmd.Context(), args[0])
				return err
			})
			if err != nil {
				// A restorable archive whose data fails verification still
				// gets its report; the error then sets the exit code.
				if errors.Is(err, drapp.ErrIntegrityFailed) {
					if writeErr := writeBackupVerifyResult(cmd, result, opts.JSONOutput); writeErr != nil {
						return writeErr
					}
				}
				return err
			}
			return writeBackupVerifyResult(cmd, result, opts.JSONOutput)
		},
	}
	return cmd
}

type backupIssueOutput struct {
	StreamPath string `json:"stream_path"`
	Code       string `json:"code"`
	Message    string `json:"message"`
}

type backupVerifyOutput struct {
	InputPath       string              `json:"input_path"`
	Valid           bool                `json:"valid"`
	FormatVersion   int                 `json:"format_version"`
	CreatedAt       string              `json:"created_at,omitempty"`
	LedgerDBVersion string              `json:"ledgerdb_version,omitempty"`
	BundleHash      string              `json:"bundle_hash"`
	VerifiedFiles   int                 `json:"verified_files"`
	RestoredFiles   int                 `json:"restored_files"`
	IncludesSidecar bool                `json:"includes_sidecar"`
	Streams         int                 `json:"streams"`
	IntegrityValid  int                 `json:"integrity_valid"`
	Issues          []backupIssueOutput `json:"issues,omitempty"`
}

func writeBackupVerifyResult(cmd *cobra.Command, result drapp.BackupVerifyResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		payload := backupVerifyOutput{
			InputPath:       result.InputPath,
			Valid:           result.Valid,
			FormatVersion:   result.FormatVersion,
			CreatedAt:       formatBackupTime(result.CreatedAt),
			LedgerDBVersion: result.LedgerDBVersion,
			BundleHash:      result.BundleHash,
			VerifiedFiles:   result.VerifiedFiles,
			RestoredFiles:   result.RestoredFiles,
			IncludesSidecar: result.IncludesSidecar,
			Streams:         result.Streams,
			IntegrityValid:  result.IntegrityValid,
		}
		for _, issue := range result.Issues {
			payload.Issues = append(payload.Issues, backupIssueOutput{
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
	status := ui.ok("OK")
	if !result.Valid {
		status = ui.err("FAILED")
	}
	rows := [][2]string{
		{"Backup", fmt.Sprintf("%s %s", status, result.InputPath)},
		{"Format", fmt.Sprintf("v%d (%d files hashed)", result.FormatVersion, result.VerifiedFiles)},
		{"Bundle Hash", result.BundleHash},
	}
	if created := formatBackupTime(result.CreatedAt); created != "" {
		rows = append(rows, [2]string{"Created At", created})
	}
	if result.LedgerDBVersion != "" {
		rows = append(rows, [2]string{"Written By", "ledgerdb " + result.LedgerDBVersion})
	}
	rows = append(rows, [2]string{"Integrity", fmt.Sprintf("%d/%d streams valid", result.IntegrityValid, result.Streams)})
	if err := writeBackupRows(out, ui, rows); err != nil {
		return err
	}
	for _, issue := range result.Issues {
		if _, err := fmt.Fprintf(out, "- %s [%s] %s\n", issue.StreamPath, issue.Code, issue.Message); err != nil {
			return err
		}
	}
	return nil
}

func writeBackupRows(out io.Writer, ui renderer, rows [][2]string) error {
	for _, row := range rows {
		if err := writeKV(out, ui, row[0], row[1]); err != nil {
			return err
		}
	}
	return nil
}

func formatBackupTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.Format(backupTimeFormat)
}

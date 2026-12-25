package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	repoapp "github.com/osvaldoandrade/ledgerdb/internal/app/repo"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/spf13/cobra"
)

func init() {
	registerCommand("", newRepairCmd)
}

func newRepairCmd(opts *RootOptions) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "repair",
		Short: "Repair repository metadata",
		Args:  groupArgs,
		RunE:  runHelp,
		// The root hook loads db.yaml and fails when it is damaged, or missing
		// while the documents mix formats: exactly what these commands fix.
		PersistentPreRunE: repairPreRun(opts),
	}
	cmd.AddCommand(newRepairManifestCmd(opts))
	return cmd
}

// repairPreRun performs the root hook's duties except loading the manifest.
func repairPreRun(opts *RootOptions) func(*cobra.Command, []string) error {
	return func(cmd *cobra.Command, _ []string) error {
		if strings.TrimSpace(opts.SignKey) != "" {
			opts.SignCommits = true
		}
		return configureLogger(cmd, opts)
	}
}

func newRepairManifestCmd(opts *RootOptions) *cobra.Command {
	var layout string
	var historyMode string
	var force bool
	cmd := &cobra.Command{
		Use:   "manifest",
		Short: "Write db.yaml from the repository's documents",
		Long: `Write db.yaml (which git does not version, so clones lack it) from the
stream format detected in the documents on refs/heads/main.

Layout and history mode come from --layout/--history-mode, else from the
documents, else from the existing db.yaml, else the defaults (sharded,
append). Name, created_at and applied_migrations of an existing db.yaml are
kept. A value that contradicts the documents or a readable db.yaml is only
written with --force; when collections disagree on the format, pass both
--layout and --history-mode together with --force.`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			repairOpts, err := parseRepairManifestFlags(cmd, layout, historyMode, force)
			if err != nil {
				return err
			}
			service := repoapp.NewRepairManifestService(manifestRepairAdapter{git: opts.process().git})
			result, err := service.Repair(cmd.Context(), opts.RepoPath, repairOpts)
			if err != nil {
				return repairManifestError(err)
			}
			return writeRepairManifestResult(cmd, result, opts.JSONOutput)
		},
	}
	cmd.Flags().StringVar(&layout, "layout", "", "Stream layout to record (flat, sharded); detected when omitted")
	cmd.Flags().StringVar(&historyMode, "history-mode", "", "History mode to record (append, amend); detected when omitted")
	cmd.Flags().BoolVar(&force, "force", false, "Write even when it contradicts the documents or the existing db.yaml")
	return cmd
}

func parseRepairManifestFlags(cmd *cobra.Command, layout, historyMode string, force bool) (repoapp.RepairManifestOptions, error) {
	repairOpts := repoapp.RepairManifestOptions{Force: force}
	if cmd.Flags().Changed("layout") {
		parsed, err := domain.ParseStreamLayout(layout)
		if err != nil {
			return repairOpts, ExitError{Code: ExitInvalid, Kind: KindValidation, Err: err}
		}
		repairOpts.StreamLayout = parsed
	}
	if cmd.Flags().Changed("history-mode") {
		parsed, err := domain.ParseHistoryMode(historyMode)
		if err != nil {
			return repairOpts, ExitError{Code: ExitInvalid, Kind: KindValidation, Err: err}
		}
		repairOpts.HistoryMode = parsed
	}
	return repairOpts, nil
}

// repairManifestError adds the flag-level remedy to the service's refusals.
func repairManifestError(err error) error {
	switch {
	case errors.Is(err, repoapp.ErrRepairNeedsFormat):
		return ExitError{Code: ExitInvalid, Kind: KindValidation, Err: err,
			Message: err.Error() + " with --layout and --history-mode (plus --force)"}
	case errors.Is(err, repoapp.ErrRepairNeedsForce):
		return ExitError{Code: ExitConflict, Kind: KindConflict, Err: err,
			Message: err.Error() + "; rerun with --force to write it anyway"}
	default:
		return err
	}
}

// manifestRepairAdapter binds the repair service to the git repository; git
// is the runtime of the process it runs in, through whose handles the
// documents are read.
type manifestRepairAdapter struct {
	git *gitrepo.Runtime
}

func (a manifestRepairAdapter) DetectFormat(ctx context.Context, path string) (repoapp.DetectedFormat, error) {
	format, err := a.git.DetectStreamFormat(ctx, path)
	if errors.Is(err, domain.ErrFormatAmbiguous) {
		return repoapp.DetectedFormat{Ambiguous: true, Detail: err.Error()}, nil
	}
	if err != nil {
		return repoapp.DetectedFormat{}, err
	}
	return repoapp.DetectedFormat{
		Found:       format.Found,
		Layout:      format.Layout,
		HistoryMode: format.HistoryMode,
		Ref:         format.Ref,
		Collections: format.Collections,
	}, nil
}

func (manifestRepairAdapter) ReadManifestFile(_ context.Context, path string) (repoapp.ManifestFile, error) {
	file, err := gitrepo.ReadManifestFile(path)
	if err != nil {
		return repoapp.ManifestFile{}, err
	}
	problems := make([]string, 0, len(file.Problems))
	for _, problem := range file.Problems {
		problems = append(problems, problem.Error())
	}
	return repoapp.ManifestFile{Exists: file.Exists, Manifest: file.Manifest, Problems: problems}, nil
}

func (manifestRepairAdapter) ReplaceManifest(_ context.Context, path string, manifest domain.Manifest) error {
	return gitrepo.WriteManifestFile(path, manifest, true)
}

type repairManifestOutput struct {
	Path         string                `json:"path"`
	ManifestPath string                `json:"manifest_path"`
	Action       string                `json:"action"`
	Manifest     repairManifestFields  `json:"manifest"`
	Previous     *repairManifestFields `json:"previous,omitempty"`
	Detected     repairDetectedFormat  `json:"detected"`
	Warnings     []string              `json:"warnings"`
}

type repairManifestFields struct {
	Version      int    `json:"version"`
	Name         string `json:"name"`
	StreamLayout string `json:"stream_layout"`
	HistoryMode  string `json:"history_mode"`
	CreatedAt    string `json:"created_at,omitempty"`
}

type repairDetectedFormat struct {
	Found        bool   `json:"found"`
	StreamLayout string `json:"stream_layout,omitempty"`
	HistoryMode  string `json:"history_mode,omitempty"`
	Ref          string `json:"ref,omitempty"`
	Collections  int    `json:"collections"`
	Ambiguous    bool   `json:"ambiguous"`
	Detail       string `json:"detail,omitempty"`
}

func toRepairManifestFields(manifest domain.Manifest) repairManifestFields {
	fields := repairManifestFields{
		Version:      manifest.Version,
		Name:         manifest.Name,
		StreamLayout: string(manifest.StreamLayout),
		HistoryMode:  string(manifest.HistoryMode),
	}
	if !manifest.CreatedAt.IsZero() {
		fields.CreatedAt = manifest.CreatedAt.UTC().Format(time.RFC3339Nano)
	}
	return fields
}

func writeRepairManifestResult(cmd *cobra.Command, result repoapp.RepairManifestResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	manifestPath := filepath.Join(result.Path, domain.ManifestFileName)
	if asJSON {
		output := repairManifestOutput{
			Path:         result.Path,
			ManifestPath: manifestPath,
			Action:       string(result.Action),
			Manifest:     toRepairManifestFields(result.Manifest),
			Detected: repairDetectedFormat{
				Found:        result.Detected.Found,
				StreamLayout: string(result.Detected.Layout),
				HistoryMode:  string(result.Detected.HistoryMode),
				Ref:          result.Detected.Ref,
				Collections:  result.Detected.Collections,
				Ambiguous:    result.Detected.Ambiguous,
				Detail:       result.Detected.Detail,
			},
			Warnings: append([]string{}, result.Warnings...),
		}
		if result.Previous != nil {
			previous := toRepairManifestFields(*result.Previous)
			output.Previous = &previous
		}
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		return encoder.Encode(output)
	}

	ui := newRenderer(out, false)
	lines := [][2]string{
		{"Manifest", fmt.Sprintf("%s %s", result.Action, manifestPath)},
		{"Stream Layout", string(result.Manifest.StreamLayout)},
		{"History Mode", string(result.Manifest.HistoryMode)},
		{"Detected", describeDetectedFormat(result.Detected)},
	}
	for _, line := range lines {
		if err := writeKV(out, ui, line[0], line[1]); err != nil {
			return err
		}
	}
	for _, warning := range result.Warnings {
		if err := writeKV(out, ui, "Warning", ui.warn(warning)); err != nil {
			return err
		}
	}
	return nil
}

func describeDetectedFormat(detected repoapp.DetectedFormat) string {
	switch {
	case detected.Ambiguous:
		return "ambiguous (" + detected.Detail + ")"
	case !detected.Found:
		return "no documents to sample"
	default:
		return fmt.Sprintf("%s/%s on %s (%d collections)", detected.Layout, detected.HistoryMode, detected.Ref, detected.Collections)
	}
}

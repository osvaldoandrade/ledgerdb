package cli

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"time"

	repoapp "github.com/osvaldoandrade/ledgerdb/internal/app/repo"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/spf13/cobra"
)

// newRepairCmd builds `repair`, the group of the commands that fix
// repository metadata.
//
// Why its own pre-run (bind), which its subcommands inherit: they resolve
// --repo, but the root's pre-run also loads db.yaml and fails when it is
// damaged, or missing while the documents mix formats, which is exactly what
// these commands fix.
func newRepairCmd(opts *RootOptions) *cobra.Command {
	cmd := groupCmd("repair", "Repair repository metadata")
	cmd.PersistentPreRunE = opts.bind
	return cmd
}

// ManifestRepairer is what `repair manifest` calls on its use case, which
// is bound to the repository whose db.yaml it writes.
// repoapp.RepairManifestService implements it.
type ManifestRepairer interface {
	// Repair writes db.yaml from the documents, the existing file and opts,
	// and returns what it decided, also when it refuses or fails.
	Repair(ctx context.Context, opts repoapp.RepairManifestOptions) (repoapp.RepairManifestResult, error)
}

// newRepairManifestCmd builds `repair manifest`, which writes db.yaml from
// the format of the documents, the flags and the existing file
// (repoapp.RepairManifestService.Repair), and prints what it wrote
// (writeRepairManifestResult).
//
// Errors: a validation error (exit 2) for a --layout or --history-mode that
// does not exist, before the repository is read; repoapp.ErrRepairNeedsFormat,
// exit 2, and repoapp.ErrRepairNeedsForce, exit 4, each with the flags that
// would resolve it appended to the message (repairManifestError);
// domain.ErrRepoPathRequired for a blank --repo, exit 2; the store's
// errors, exit 1.
// Concurrency: see RootOptions.
//
// Time: O(w) | Space: O(w) for the command, where w is the number of
// warnings, plus the repair.
func newRepairManifestCmd(opts *RootOptions) *cobra.Command {
	var f struct {
		layout, historyMode string
		force               bool
	}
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
			repairOpts := repoapp.RepairManifestOptions{Force: f.force}
			var err error
			if cmd.Flags().Changed("layout") {
				if repairOpts.StreamLayout, err = domain.ParseStreamLayout(f.layout); err != nil {
					return validationError(err)
				}
			}
			if cmd.Flags().Changed("history-mode") {
				if repairOpts.HistoryMode, err = domain.ParseHistoryMode(f.historyMode); err != nil {
					return validationError(err)
				}
			}
			result, err := opts.deps.Repo.RepairManifestService(opts.Config).Repair(cmd.Context(), repairOpts)
			if err != nil {
				return repairManifestError(err)
			}
			return writeRepairManifestResult(cmd, result, opts.JSONOutput)
		},
	}
	flags := cmd.Flags()
	flags.StringVar(&f.layout, "layout", "", "Stream layout to record (flat, sharded); detected when omitted")
	flags.StringVar(&f.historyMode, "history-mode", "", "History mode to record (append, amend); detected when omitted")
	flags.BoolVar(&f.force, "force", false, "Write even when it contradicts the documents or the existing db.yaml")
	return cmd
}

// repairManifestError adds the flags that resolve them to the two refusals
// of the repair: ErrRepairNeedsFormat becomes a validation error (exit 2)
// asking for --layout and --history-mode (plus --force), ErrRepairNeedsForce
// a conflict (exit 4) asking for --force. Any other error is returned as it
// is.
//
// Guarantees: the message is err's text followed by the remedy, and the
// ExitError keeps err as its cause.
// Concurrency: pure; safe from any goroutine.
func repairManifestError(err error) error {
	switch {
	case errors.Is(err, repoapp.ErrRepairNeedsFormat):
		return ExitError{Code: ExitInvalid, Kind: KindValidation, Err: err,
			Message: err.Error() + " with --layout and --history-mode (plus --force)"}
	case errors.Is(err, repoapp.ErrRepairNeedsForce):
		return ExitError{Code: ExitConflict, Kind: KindConflict, Err: err,
			Message: err.Error() + "; rerun with --force to write it anyway"}
	}
	return err
}

// repairManifestOutput is the JSON of `repair manifest`: where db.yaml is,
// what was done to it, its content after (and before, when it existed),
// the format detected in the documents and the contradictions accepted.
//
// Invariants: Warnings is never nil, so it prints [] when empty; Action is
// one of the repoapp.RepairAction values.
type repairManifestOutput struct {
	Path         string                `json:"path"`
	ManifestPath string                `json:"manifest_path"`
	Action       string                `json:"action"`
	Manifest     repairManifestFields  `json:"manifest"`
	Previous     *repairManifestFields `json:"previous,omitempty"`
	Detected     repairDetectedFormat  `json:"detected"`
	Warnings     []string              `json:"warnings"`
}

// repairManifestFields is a manifest in the JSON of `repair manifest`, its
// creation time in UTC, RFC 3339 with nanoseconds, absent when unknown.
type repairManifestFields struct {
	Version      int    `json:"version"`
	Name         string `json:"name"`
	StreamLayout string `json:"stream_layout"`
	HistoryMode  string `json:"history_mode"`
	CreatedAt    string `json:"created_at,omitempty"`
}

// repairDetectedFormat is the format the repair detected in the documents:
// whether it found any, the format, on which ref and over how many
// collections, or that they disagree, with why.
type repairDetectedFormat struct {
	Found        bool   `json:"found"`
	StreamLayout string `json:"stream_layout,omitempty"`
	HistoryMode  string `json:"history_mode,omitempty"`
	Ref          string `json:"ref,omitempty"`
	Collections  int    `json:"collections"`
	Ambiguous    bool   `json:"ambiguous"`
	Detail       string `json:"detail,omitempty"`
}

// toRepairManifestFields returns the JSON form of manifest.
//
// Concurrency: pure; safe from any goroutine.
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

// writeRepairManifestResult prints the outcome of a repair on the stdout of
// cmd: repairManifestOutput with asJSON, else the lines Manifest (the action
// and the path), Stream Layout, History Mode and Detected, then one Warning
// line per contradiction accepted.
//
// Errors: the writer's.
// Concurrency: see RootOptions.
//
// Time: O(w) | Space: O(w), where w is the number of warnings.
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
			Warnings: orEmpty(result.Warnings),
		}
		if result.Previous != nil {
			previous := toRepairManifestFields(*result.Previous)
			output.Previous = &previous
		}
		return writeJSON(out, output)
	}

	ui := newRenderer(out, false)
	err := writeRows(out, ui, [][2]string{
		{"Manifest", fmt.Sprintf("%s %s", result.Action, manifestPath)},
		{"Stream Layout", string(result.Manifest.StreamLayout)},
		{"History Mode", string(result.Manifest.HistoryMode)},
		{"Detected", describeDetectedFormat(result.Detected)},
	})
	if err != nil {
		return err
	}
	for _, warning := range result.Warnings {
		if err := writeKV(out, ui, "Warning", ui.warn(warning)); err != nil {
			return err
		}
	}
	return nil
}

// describeDetectedFormat returns the Detected line of the text output: the
// disagreement, the absence of documents, or "<layout>/<mode> on <ref> (<n>
// collections)".
//
// Concurrency: pure; safe from any goroutine.
func describeDetectedFormat(detected repoapp.DetectedFormat) string {
	switch {
	case detected.Ambiguous:
		return "ambiguous (" + detected.Detail + ")"
	case !detected.Found:
		return "no documents to sample"
	}
	return fmt.Sprintf("%s/%s on %s (%d collections)", detected.Layout, detected.HistoryMode, detected.Ref, detected.Collections)
}

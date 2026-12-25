package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/spf13/cobra"
)

func newIntegrityCmd(opts *RootOptions) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "integrity",
		Short: "Verify ledger integrity",
		Args:  groupArgs,
		RunE:  runHelp,
	}
	cmd.AddCommand(newIntegrityVerifyCmd(opts))
	return cmd
}

func newIntegrityVerifyCmd(opts *RootOptions) *cobra.Command {
	var deep bool
	var incremental bool
	var since string
	var workers int
	var failOnIssues bool
	cmd := &cobra.Command{
		Use:   "verify",
		Short: "Verify hash chains and report corruption",
		Long: `Verify every document stream: HEAD present, transactions decodable and
valid, and the hash chain linked from the head without duplicates, cycles or
orphans. Without --incremental or --since the verify is full and read-only.

--deep also replays every patch and checks that the state/ snapshot equals the
document rebuilt from the stream (issue code state_mismatch).

--incremental verifies only the streams changed since the last successful
incremental run, recorded in refs/ledgerdb/verified (refs/ledgerdb/verified-deep
with --deep), and advances that ref when no issue is found. The first run
verifies everything.

--since <commit> verifies only the streams changed since a commit and records
nothing.

By default the command exits 0 and reports issues in its output. With
--fail-on-issues it exits 4 (conflict) when any issue is found, so schedulers
and alerting can act on the exit code.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if incremental && strings.TrimSpace(since) != "" {
				return validationError(errors.New("--incremental and --since cannot be used together"))
			}
			if workers < 0 {
				return validationError(errors.New("--workers must be zero or greater"))
			}
			store := newGitStore(opts)
			service := integrityapp.NewVerifyService(
				store,
				store,
				txv3.Decoder{},
				hash.SHA256{},
				jsonpatch.Patcher{},
			)
			var result integrityapp.VerifyResult
			spin := spinnerEnabled(cmd.ErrOrStderr(), opts.JSONOutput)
			label := newRenderer(cmd.ErrOrStderr(), opts.JSONOutput).accent("Verifying integrity")
			err := withSpinner(cmd.Context(), cmd.ErrOrStderr(), spin, label, func() error {
				var err error
				result, err = service.Verify(cmd.Context(), opts.RepoPath, integrityapp.VerifyOptions{
					Deep:        deep,
					Incremental: incremental,
					Since:       since,
					Workers:     workers,
				})
				return err
			})
			if errors.Is(err, integrityapp.ErrBaseCommitNotFound) {
				return validationError(err)
			}
			if err != nil {
				return err
			}
			if err := writeIntegrityResult(cmd, result, opts.JSONOutput); err != nil {
				return err
			}
			if failOnIssues && len(result.Issues) > 0 {
				return ExitError{
					Code: ExitConflict,
					Kind: KindConflict,
					Err:  fmt.Errorf("integrity verify found %d issue(s) in %d stream(s)", len(result.Issues), result.Streams-result.Valid),
				}
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&deep, "deep", false, "Rebuild documents by applying patches and compare them with state/")
	cmd.Flags().BoolVar(&incremental, "incremental", false, "Verify only streams changed since the last incremental run (refs/ledgerdb/verified) and advance it")
	cmd.Flags().StringVar(&since, "since", "", "Verify only streams changed since this commit (records nothing)")
	cmd.Flags().IntVar(&workers, "workers", 0, "Parallel verification workers (0 = number of CPUs)")
	cmd.Flags().BoolVar(&failOnIssues, "fail-on-issues", false, "Exit with code 4 when any issue is found (default: report and exit 0)")
	return cmd
}

// validationError reports a usage problem with the validation kind and exit
// code (2) without adding a sentinel to the shared error table.
func validationError(err error) error {
	return ExitError{Code: ExitInvalid, Kind: KindValidation, Err: err}
}

type integrityOutput struct {
	Streams int                    `json:"streams"`
	Valid   int                    `json:"valid"`
	Issues  []integrityIssueOutput `json:"issues,omitempty"`
	// Set only by --incremental and --since, so the default (full) output
	// keeps its historical shape.
	Mode        string `json:"mode,omitempty"`
	BaseCommit  string `json:"base_commit,omitempty"`
	Commit      string `json:"commit,omitempty"`
	VerifiedRef string `json:"verified_ref,omitempty"`
	RefUpdated  *bool  `json:"ref_updated,omitempty"`
}

type integrityIssueOutput struct {
	StreamPath string `json:"stream_path"`
	Code       string `json:"code"`
	Message    string `json:"message"`
}

func writeIntegrityResult(cmd *cobra.Command, result integrityapp.VerifyResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		payload := integrityOutput{
			Streams: result.Streams,
			Valid:   result.Valid,
			Issues:  make([]integrityIssueOutput, 0, len(result.Issues)),
		}
		if result.Mode != "" && result.Mode != integrityapp.ModeFull {
			payload.Mode = result.Mode
			payload.BaseCommit = result.BaseCommit
			payload.Commit = result.Commit
		}
		if result.Mode == integrityapp.ModeIncremental {
			updated := result.RefUpdated
			payload.VerifiedRef = result.VerifiedRef
			payload.RefUpdated = &updated
		}
		for _, issue := range result.Issues {
			payload.Issues = append(payload.Issues, integrityIssueOutput{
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
	if err := writeIntegrityScope(out, ui, result); err != nil {
		return err
	}
	if result.Streams > 0 {
		ratio := float64(result.Valid) / float64(result.Streams)
		if _, err := fmt.Fprintf(out, "%s %s %d/%d\n", ui.key("Integrity"), ui.bar(24, ratio), result.Valid, result.Streams); err != nil {
			return err
		}
	}

	if len(result.Issues) == 0 {
		_, err := fmt.Fprintf(out, "%s: %d stream(s) verified\n", ui.ok("OK"), result.Streams)
		return err
	}

	if _, err := fmt.Fprintf(out, "%s %d stream(s): %d ok, %d issue(s)\n", ui.warn("Issues"), result.Streams, result.Valid, len(result.Issues)); err != nil {
		return err
	}
	for _, issue := range result.Issues {
		code := issue.Code
		if ui.color {
			code = ui.err(code)
		}
		if _, err := fmt.Fprintf(out, "- %s [%s] %s\n", issue.StreamPath, code, issue.Message); err != nil {
			return err
		}
	}
	return nil
}

// writeIntegrityScope prints what an incremental or --since run covered; a
// full verify prints nothing extra.
func writeIntegrityScope(out io.Writer, ui renderer, result integrityapp.VerifyResult) error {
	switch result.Mode {
	case integrityapp.ModeIncremental, integrityapp.ModeSince:
	default:
		return nil
	}
	scope := "all streams (no previous verification)"
	if result.BaseCommit != "" {
		scope = "streams changed since " + shortCommit(result.BaseCommit)
	}
	if _, err := fmt.Fprintf(out, "%s: %s, %s\n", ui.key("Mode"), result.Mode, scope); err != nil {
		return err
	}
	if result.Mode != integrityapp.ModeIncremental {
		return nil
	}
	state := "unchanged"
	if result.RefUpdated {
		state = "advanced to " + shortCommit(result.Commit)
	}
	_, err := fmt.Fprintf(out, "%s: %s %s\n", ui.key("Verified"), result.VerifiedRef, state)
	return err
}

func shortCommit(hash string) string {
	if len(hash) > 12 {
		return hash[:12]
	}
	return hash
}

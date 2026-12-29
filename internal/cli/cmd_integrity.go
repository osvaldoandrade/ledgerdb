package cli

import (
	"context"
	"errors"
	"fmt"
	"io"

	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
	"github.com/spf13/cobra"
)

// newIntegrityCmd builds `integrity`, the group of the commands that check
// the hash chains.
func newIntegrityCmd(*RootOptions) *cobra.Command {
	return groupCmd("integrity", "Verify ledger integrity")
}

// IntegrityVerifier is what `integrity verify` calls on its use case, which
// is bound to the repository of the invocation. integrityapp.VerifyService
// implements it.
type IntegrityVerifier interface {
	// Verify checks the streams opts selects and reports their problems as
	// issues, not as an error.
	Verify(ctx context.Context, opts integrityapp.VerifyOptions) (integrityapp.VerifyResult, error)
}

// newIntegrityVerifyCmd builds `integrity verify`, which checks the streams
// of the repository (integrityapp.VerifyService.Verify) behind the spinner,
// prints the report (writeIntegrityResult) and, with --fail-on-issues,
// fails when it found any issue.
//
// Errors: a validation error for --incremental together with --since
// (integrityapp.VerifyOptions.Validate's rule, in the words of the flags),
// or for negative --workers, before the repository is touched, and for a
// --since commit that does not resolve (the verify's error wraps
// integrityapp.ErrBaseCommitNotFound), all exit 2; with --fail-on-issues, a
// conflict (exit 4) counting the issues and the streams that have them,
// after the report is printed; the other errors of the verify, exit 1.
// Issues alone are no error.
// Concurrency: see RootOptions; the verify runs its own workers, which have
// ended when it returns.
// Why the flags write into integrityapp.VerifyOptions: they are its fields,
// beside --fail-on-issues, which only the command reads.
//
// Time: O(i) | Space: O(i) for the command, where i is the number of issues,
// plus the verify.
func newIntegrityVerifyCmd(opts *RootOptions) *cobra.Command {
	var f struct {
		integrityapp.VerifyOptions
		failOnIssues bool
	}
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
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if errors.Is(f.Validate(), integrityapp.ErrConflictingOptions) {
				return validationError(errors.New("--incremental and --since cannot be used together"))
			}
			if f.Workers < 0 {
				return validationError(errors.New("--workers must be zero or greater"))
			}
			service := opts.deps.Inspect.VerifyService(opts.Config)
			var result integrityapp.VerifyResult
			err := spin(cmd, opts.JSONOutput, renderer.accent, "Verifying integrity", func() (err error) {
				result, err = service.Verify(cmd.Context(), f.VerifyOptions)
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
			if !f.failOnIssues || len(result.Issues) == 0 {
				return nil
			}
			return ExitError{
				Code: ExitConflict,
				Kind: KindConflict,
				Err:  fmt.Errorf("integrity verify found %d issue(s) in %d stream(s)", len(result.Issues), result.Streams-result.Valid),
			}
		},
	}
	flags := cmd.Flags()
	flags.BoolVar(&f.Deep, "deep", false, "Rebuild documents by applying patches and compare them with state/")
	flags.BoolVar(&f.Incremental, "incremental", false, "Verify only streams changed since the last incremental run (refs/ledgerdb/verified) and advance it")
	flags.StringVar(&f.Since, "since", "", "Verify only streams changed since this commit (records nothing)")
	flags.IntVar(&f.Workers, "workers", 0, "Parallel verification workers (0 = number of CPUs)")
	flags.BoolVar(&f.failOnIssues, "fail-on-issues", false, "Exit with code 4 when any issue is found (default: report and exit 0)")
	return cmd
}

// integrityOutput is the JSON of `integrity verify`: the streams verified,
// the valid ones and the issues of the others.
//
// Invariants: Issues is absent when there is none; the scope fields are set
// only by --incremental and --since, and the ref fields only by
// --incremental, so the default (full) output keeps its historical shape.
type integrityOutput struct {
	Streams     int           `json:"streams"`
	Valid       int           `json:"valid"`
	Issues      []issueOutput `json:"issues,omitempty"`
	Mode        string        `json:"mode,omitempty"`
	BaseCommit  string        `json:"base_commit,omitempty"`
	Commit      string        `json:"commit,omitempty"`
	VerifiedRef string        `json:"verified_ref,omitempty"`
	RefUpdated  *bool         `json:"ref_updated,omitempty"`
}

// writeIntegrityResult prints the report of a verify on the stdout of cmd:
// integrityOutput with asJSON, else the scope of a partial verify
// (writeIntegrityScope), a bar of the valid share of the streams, and "OK"
// or the issues, one line each.
//
// Errors: the writer's; no line is written after the first error.
// Concurrency: see RootOptions.
//
// Time: O(i) | Space: O(i) with asJSON, O(1) without, where i is the number
// of issues.
func writeIntegrityResult(cmd *cobra.Command, result integrityapp.VerifyResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		payload := integrityOutput{Streams: result.Streams, Valid: result.Valid, Issues: issueOutputs(result.Issues)}
		if result.Mode != "" && result.Mode != integrityapp.ModeFull {
			payload.Mode, payload.BaseCommit, payload.Commit = result.Mode, result.BaseCommit, result.Commit
		}
		if result.Mode == integrityapp.ModeIncremental {
			updated := result.RefUpdated
			payload.VerifiedRef, payload.RefUpdated = result.VerifiedRef, &updated
		}
		return writeJSON(out, payload)
	}

	ui := newRenderer(out, false)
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
	return writeIssues(out, ui, result.Issues)
}

// writeIntegrityScope writes what a partial verify covered: for
// --incremental and --since, the line Mode with the commit the changes were
// computed from (all streams on a first incremental run), and for
// --incremental the line Verified with the ref and whether it advanced. A
// full verify writes nothing.
//
// Errors: the writer's.
// Concurrency: as safe as out.
//
// Time: O(1) | Space: O(1).
func writeIntegrityScope(out io.Writer, ui renderer, result integrityapp.VerifyResult) error {
	if result.Mode != integrityapp.ModeIncremental && result.Mode != integrityapp.ModeSince {
		return nil
	}
	scope := "all streams (no previous verification)"
	if result.BaseCommit != "" {
		scope = "streams changed since " + shortHash(result.BaseCommit)
	}
	if _, err := fmt.Fprintf(out, "%s: %s, %s\n", ui.key("Mode"), result.Mode, scope); err != nil {
		return err
	}
	if result.Mode != integrityapp.ModeIncremental {
		return nil
	}
	state := "unchanged"
	if result.RefUpdated {
		state = "advanced to " + shortHash(result.Commit)
	}
	_, err := fmt.Fprintf(out, "%s: %s %s\n", ui.key("Verified"), result.VerifiedRef, state)
	return err
}

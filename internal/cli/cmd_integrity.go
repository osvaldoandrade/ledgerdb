package cli

import (
	"context"
	"errors"
	"fmt"

	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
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

// integrityFlags are the flags of `integrity verify`: the options of the
// verify, which the flags write into, and --fail-on-issues, which only the
// command reads.
type integrityFlags struct {
	integrityapp.VerifyOptions
	failOnIssues bool
}

// newIntegrityVerifyCmd builds `integrity verify`, which checks the streams
// of the repository (integrityapp.VerifyService.Verify) behind the spinner,
// prints the report (writeIntegrityResult) and, with --fail-on-issues,
// fails when it found any issue (integrityFlags.verdict).
//
// Errors: those of integrityFlags.check, before the repository is touched;
// integrityapp.ErrBaseCommitNotFound, wrapped, for a --since commit that
// does not resolve; those of integrityFlags.verdict, after the report is
// printed; the other errors of the verify. Issues alone are no error.
// Concurrency: see RootOptions; the verify runs its own workers, which have
// ended when it returns.
//
// Time: O(1) | Space: O(1) to build. RunE: O(i) | O(i), where i is the number
// of issues, plus the verify.
func newIntegrityVerifyCmd(opts *RootOptions) *cobra.Command {
	var f integrityFlags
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
			if err := f.check(); err != nil {
				return err
			}
			service := opts.deps.Inspect.VerifyService(opts.Config)
			var result integrityapp.VerifyResult
			err := spin(cmd, opts.JSONOutput, renderer.accent, "Verifying integrity", func() (err error) {
				result, err = service.Verify(cmd.Context(), f.VerifyOptions)
				return err
			})
			if err != nil {
				return err
			}
			if err := writeIntegrityResult(cmd, result, opts.JSONOutput); err != nil {
				return err
			}
			return f.verdict(result)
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

// check refuses the flags a verify cannot run with, in the words of the
// flags: --incremental together with --since
// (integrityapp.VerifyOptions.Validate's rule), then a negative --workers.
//
// Errors: a validation error (exit 2) for each.
func (f *integrityFlags) check() error {
	if errors.Is(f.Validate(), integrityapp.ErrConflictingOptions) {
		return validationError(errors.New("--incremental and --since cannot be used together"))
	}
	if f.Workers < 0 {
		return validationError(errors.New("--workers must be zero or greater"))
	}
	return nil
}

// verdict is the error `integrity verify --fail-on-issues` ends with once
// its report is printed: nil without the flag or without issues, else a
// conflict (exit 4) that counts the issues and the streams that have them.
func (f *integrityFlags) verdict(result integrityapp.VerifyResult) error {
	if !f.failOnIssues || len(result.Issues) == 0 {
		return nil
	}
	return ExitError{
		Code: ExitConflict,
		Kind: KindConflict,
		Err:  fmt.Errorf("integrity verify found %d issue(s) in %d stream(s)", len(result.Issues), result.Streams-result.Valid),
	}
}

// integrityOutput is the JSON of `integrity verify`: the streams verified,
// the valid ones and the issues of the others.
//
// Invariants: Issues is absent when there is none; the scope fields are set
// only by --incremental and --since, and the ref fields only by
// --incremental, so the default (full) output is the counts and the issues
// alone, the shape its clients read.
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
// integrityOutput with asJSON (toIntegrityOutput), else the scope of a
// partial verify (integrityScope), a bar of the valid share of the streams,
// and "OK" or the issues, one line each.
//
// Errors: the writer's; no line is written after the first error.
// Concurrency: see RootOptions.
//
// Time: O(i) | Space: O(i) with asJSON, O(1) without, where i is the number
// of issues.
func writeIntegrityResult(cmd *cobra.Command, result integrityapp.VerifyResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		return writeJSON(out, toIntegrityOutput(result))
	}

	w := newLineWriter(out)
	w.integrityScope(result)
	if result.Streams > 0 {
		ratio := float64(result.Valid) / float64(result.Streams)
		w.printf("%s %s %d/%d\n", w.ui.key("Integrity"), w.ui.bar(24, ratio), result.Valid, result.Streams)
	}
	if len(result.Issues) == 0 {
		w.printf("%s: %d stream(s) verified\n", w.ui.ok("OK"), result.Streams)
		return w.end()
	}
	w.printf("%s %d stream(s): %d ok, %d issue(s)\n", w.ui.warn("Issues"), result.Streams, result.Valid, len(result.Issues))
	w.issues(w.ui, result.Issues)
	return w.end()
}

// toIntegrityOutput returns the JSON form of result: the counts and the
// issues always, the scope only for a partial verify (--incremental,
// --since), and the ref with whether it advanced only for --incremental.
//
// Concurrency: pure; safe from any goroutine.
//
// Time: O(i) | Space: O(i), where i is the number of issues.
func toIntegrityOutput(result integrityapp.VerifyResult) integrityOutput {
	payload := integrityOutput{Streams: result.Streams, Valid: result.Valid, Issues: issueOutputs(result.Issues)}
	if result.Mode != "" && result.Mode != integrityapp.ModeFull {
		payload.Mode, payload.BaseCommit, payload.Commit = result.Mode, result.BaseCommit, result.Commit
	}
	if result.Mode == integrityapp.ModeIncremental {
		updated := result.RefUpdated
		payload.VerifiedRef, payload.RefUpdated = result.VerifiedRef, &updated
	}
	return payload
}

// integrityScope adds what a partial verify covered: for --incremental and
// --since, the line Mode with the commit the changes were computed from (all
// streams on a first incremental run), and for --incremental the line
// Verified with the ref and whether it advanced. A full verify adds nothing.
//
// Time: O(1) | Space: O(1), plus at most two writes.
func (w *lineWriter) integrityScope(result integrityapp.VerifyResult) {
	if result.Mode != integrityapp.ModeIncremental && result.Mode != integrityapp.ModeSince {
		return
	}
	scope := "all streams (no previous verification)"
	if result.BaseCommit != "" {
		scope = "streams changed since " + domain.ShortHash(result.BaseCommit)
	}
	w.printf("%s: %s, %s\n", w.ui.key("Mode"), result.Mode, scope)
	if result.Mode != integrityapp.ModeIncremental {
		return
	}
	state := "unchanged"
	if result.RefUpdated {
		state = "advanced to " + domain.ShortHash(result.Commit)
	}
	w.printf("%s: %s %s\n", w.ui.key("Verified"), result.VerifiedRef, state)
}

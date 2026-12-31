package doctor

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Service builds diagnosis reports.
//
// Concurrency: the fields are set by NewService and never change, so
// Diagnose may run from several goroutines at once when the ports allow it.
type Service struct {
	repoPath  string
	inspector RepoInspector
	sidecar   SidecarProbe
	clock     chain.Clock
}

// NewService builds a Service bound to the repository at repoPath, over
// ports whose inspector is bound to the same repository. A blank repoPath is
// kept as it is and refused by Diagnose. ports.Sidecar may be nil (see
// Ports); Diagnose fails without ports.Inspector or ports.Clock.
func NewService(repoPath string, ports Ports) *Service {
	return &Service{repoPath: repoPath, inspector: ports.Inspector, sidecar: ports.Sidecar, clock: ports.Clock}
}

// Diagnose inspects the repository the service is bound to and grades what
// it finds.
//
// Requires: the bound path is not blank; the service has its inspector and
// clock.
// Guarantees: every problem of the repository becomes a check, including a
// DetectFormat or Remote port that fails (its message is kept in the facts);
// the report's status is the worst status of its checks.
// Errors: domain.ErrRepoPathRequired for a blank bound path, then an error
// for a service without its inspector or clock (no composition root builds
// a service without its ports: the characterization tests pin this error),
// then the inspector's error, wrapped, when the repository cannot be
// inspected at all (also when a cancellation is why: the cause stays
// matchable); then ctx.Err() itself when ctx has ended by the time a port
// call returned, after an inspection that succeeded and after any later
// port, whatever it returned. Each comes with a zero report and no later
// port called.
// Concurrency: see Service. The ports only read, so a diagnosis may run
// while another process writes the repository.
// Why an ended context is an error and not a check: a port cut short by a
// cancellation or a deadline says nothing about the repository, and its
// error would be graded as damage.
//
// Time: O(L·log L + c), plus the ports' reads | Space: O(L), where L is the
// number of lock files and c the commits walked to measure the sidecar lag
// (at most SidecarLagWalkLimit).
func (s *Service) Diagnose(ctx context.Context, opts Options) (Report, error) {
	if err := domain.RequireRepoPath(s.repoPath); err != nil {
		return Report{}, err
	}
	if s.inspector == nil || s.clock == nil {
		return Report{}, errors.New("doctor: missing dependencies")
	}
	report, unreadable, err := s.gather(ctx)
	if err != nil {
		return Report{}, err
	}

	report.Checks = []Check{
		checkMainRef(report.Main),
		checkManifest(report.Manifest, report.Format, report.Consistent, unreadable),
		looseObjectsLimit.grade(report.Objects.LooseObjects, report.Objects.LooseBytes),
		packsLimit.grade(report.Objects.Packs, report.Objects.PackBytes),
		checkStaleLocks(report.StaleLocks),
		checkGCAuto(report.GCAuto),
		checkRemote(report.Remote, amendMode(report)),
	}
	if dbPath := strings.TrimSpace(opts.DBPath); dbPath != "" {
		sidecar, check, err := s.diagnoseSidecar(ctx, dbPath, report)
		if err != nil {
			return Report{}, err
		}
		report.Sidecar = &sidecar
		report.Checks = append(report.Checks, check)
	}
	report.Checks = append(report.Checks, checkMaintenance(report.Maintenance, report.MaintenanceError))

	report.Status = StatusOK
	for _, check := range report.Checks {
		if check.Status.rank() > report.Status.rank() {
			report.Status = check.Status
		}
	}
	return report, nil
}

// gather collects the facts of a report: the inspector's local facts, the
// stale locks among its lock files, the format of the documents with the
// verdict on db.yaml against it, and the comparison with the remote, in
// that order. unreadable reports that the format port failed for another
// reason than documents that disagree (domain.ErrFormatAmbiguous): the
// documents could not be read, so the manifest check must not advise a
// repair that would read them again.
//
// Guarantees: the report names the bound path; a failing DetectFormat or
// Remote port leaves only its message in the facts; the remote facts always
// name a tracking ref.
// Errors: the inspector's error, wrapped; ctx.Err() itself when ctx has
// ended after a port call (see Diagnose), and then the ports after it are
// not called.
//
// Time: O(L·log L), plus the ports' reads | Space: O(L), with L as in
// Diagnose.
func (s *Service) gather(ctx context.Context) (report Report, unreadable bool, err error) {
	facts, err := s.inspector.Inspect(ctx)
	if err != nil {
		return Report{}, false, fmt.Errorf("inspect repository: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return Report{}, false, err
	}
	now := s.clock.Now()
	report = Report{
		RepoPath:         s.repoPath,
		CheckedAt:        now,
		Main:             facts.Main,
		Manifest:         facts.Manifest,
		Objects:          facts.Objects,
		GCAuto:           facts.GCAuto,
		Maintenance:      facts.Maintenance,
		MaintenanceError: facts.MaintenanceError,
		StaleLocks:       staleLocks(facts.LockFiles, now),
	}
	if report.Format, err = s.inspector.DetectFormat(ctx); err != nil {
		report.Format = FormatFacts{Error: err.Error()}
		unreadable = !errors.Is(err, domain.ErrFormatAmbiguous)
	}
	if err := ctx.Err(); err != nil {
		return Report{}, false, err
	}
	report.Consistent = consistent(report.Manifest, report.Format)
	if report.Remote, err = s.inspector.Remote(ctx, facts.Main.Hash); err != nil {
		report.Remote = RemoteFacts{Error: err.Error()}
	}
	if err := ctx.Err(); err != nil {
		return Report{}, false, err
	}
	if report.Remote.TrackingRef == "" {
		report.Remote.TrackingRef = RemoteTrackingRef
	}
	return report, unreadable, nil
}

// The checks below grade one group of facts each. Every switch is a decision
// table read top to bottom: the first row whose condition holds gives the
// status, the message and the remedy, so the order of the rows is the
// precedence the characterization tests pin. A row with a remedy is built
// by advise, which puts the hint of the remedy in its message. The rows
// build their message only when chosen (a table of values would build every
// message, and read a nil record). The checks are pure and safe from any
// goroutine; each costs O(m) time and space for a message of length m.

// diagnoseSidecar compares the sidecar at dbPath with main and grades the
// lag. A sidecar that cannot be read is critical, and so is one that indexes
// history main does not have, since its queries would answer from another
// history; a sidecar that is merely behind warns.
//
// Guarantees: facts.BehindCommits is -1 unless the lag was measured; the
// history is walked only when main and the sidecar's commit both exist and
// differ.
// Errors: ctx.Err() itself when ctx has ended after the probe or the walk
// (see Diagnose); otherwise none: a failing probe or walk becomes the check
// and facts.Error.
//
// Time: O(c), plus the probe | Space: O(1), with c as in Diagnose.
func (s *Service) diagnoseSidecar(ctx context.Context, dbPath string, report Report) (SidecarFacts, Check, error) {
	facts := SidecarFacts{Path: dbPath, BehindCommits: -1}
	// No composition root builds a service without a probe; the
	// characterization tests pin this check.
	if s.sidecar == nil {
		facts.Error = "sidecar probe not configured"
		return facts, Check{CheckSidecar, StatusWarn, facts.Error, RemedyNone}, nil
	}
	head, err := s.sidecar.IndexHead(ctx, dbPath)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return SidecarFacts{}, Check{}, ctxErr
	}
	if err != nil {
		facts.Error = err.Error()
		return facts, Check{CheckSidecar, StatusCritical, "cannot read the index sidecar: " + facts.Error, RemedyNone}, nil
	}
	facts.Exists, facts.LastCommit = head.Exists, head.LastCommit
	main := report.Main
	switch {
	case !head.Exists:
		return facts, advise(CheckSidecar, StatusWarn, RemedyIndexSync, "index sidecar %s not found: %s", dbPath), nil
	case main.Error != "":
		return facts, Check{CheckSidecar, StatusWarn, "cannot compare the sidecar with an unusable refs/heads/main", RemedyNone}, nil
	case head.LastCommit == "" && !main.Exists:
		facts.BehindCommits = 0
		return facts, Check{CheckSidecar, StatusOK, "empty index for an empty repository", RemedyNone}, nil
	case head.LastCommit == "":
		return facts, advise(CheckSidecar, StatusWarn, RemedyIndexSync, "index sidecar was never synced: %s"), nil
	case head.LastCommit == main.Hash:
		facts.BehindCommits = 0
		return facts, Check{CheckSidecar, StatusOK, "index sidecar is at main (" + domain.ShortHash(main.Hash) + ")", RemedyNone}, nil
	case !main.Exists:
		return facts, advise(CheckSidecar, StatusCritical, RemedyIndexRebuild,
			"index sidecar points to %s but the repository has no commits: %s", domain.ShortHash(head.LastCommit)), nil
	}
	return s.measureSidecarLag(ctx, main.Hash, amendMode(report), facts)
}

// measureSidecarLag walks first parents from mainHash looking for the
// sidecar's commit, at most SidecarLagWalkLimit of them, and grades what the
// walk finds. A measured lag wins over a truncated walk and over amend mode;
// in amend mode a commit that is not found is expected (amend commits have
// no parent, and the next sync rebuilds), so it is a warning rather than a
// sign of rewritten history.
//
// Requires: facts.LastCommit is set and differs from mainHash.
// Errors: ctx.Err() itself when ctx has ended after the walk (see
// Diagnose); otherwise none: a failing walk becomes the check and
// facts.Error.
//
// Time: O(c) | Space: O(1), with c as in Diagnose.
func (s *Service) measureSidecarLag(ctx context.Context, mainHash string, amend bool, facts SidecarFacts) (SidecarFacts, Check, error) {
	lag, err := s.inspector.CommitsBehind(ctx, facts.LastCommit, mainHash, SidecarLagWalkLimit)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return SidecarFacts{}, Check{}, ctxErr
	}
	switch {
	case err != nil:
		facts.Error = err.Error()
		return facts, Check{CheckSidecar, StatusWarn, "index sidecar is behind main; lag unknown: " + facts.Error, RemedyNone}, nil
	case lag.Found:
		facts.BehindCommits = lag.Commits
		return facts, advise(CheckSidecar, StatusWarn, RemedyIndexSync, "index sidecar is %d commit(s) behind main: %s", lag.Commits), nil
	case lag.Truncated:
		return facts, advise(CheckSidecar, StatusWarn, RemedyIndexSync, "index sidecar is more than %d commits behind main: %s", lag.Commits), nil
	case amend:
		return facts, advise(CheckSidecar, StatusWarn, RemedyIndexSync, "index sidecar is behind main (amend mode): %s"), nil
	case !lag.AncestorKnown:
		return facts, advise(CheckSidecar, StatusCritical, RemedyIndexSyncRebuild,
			"index sidecar points to unknown commit %s: %s", domain.ShortHash(facts.LastCommit)), nil
	}
	return facts, advise(CheckSidecar, StatusCritical, RemedyIndexRebuild,
		"index sidecar commit %s is not an ancestor of main (rewritten history or another repository): %s", domain.ShortHash(facts.LastCommit)), nil
}

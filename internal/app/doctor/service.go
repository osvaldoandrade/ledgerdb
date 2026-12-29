// Package doctor diagnoses the health of a LedgerDB repository: refs,
// manifest, object database growth, stale locks, git configuration, remote
// divergence, index sidecar lag and maintenance history.
//
// A diagnosis gathers facts through read-only ports (RepoInspector,
// SidecarProbe), then grades each fact into a Check with a status and a
// message. Grading is pure: the messages operators read and the statuses
// scripts act on follow from the facts alone, and the characterization tests
// pin every one of them.
//
// A Service is bound to one repository, the path NewService takes first,
// which the driver resolved; its inspector is bound to the same repository.
//
// Concurrency: a Service holds only its repository path and its ports and
// never changes them, so it is safe for concurrent use whenever they are.
package doctor

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Status is the outcome of a check or of the whole report. `doctor` derives
// its exit code from the status of the report.
type Status string

// The statuses, from best to worst. They are values of the JSON output.
const (
	StatusOK       Status = "ok"
	StatusWarn     Status = "warn"
	StatusCritical Status = "critical"
)

// statusRank orders the statuses from best to worst; a status missing from
// it ranks as ok. Read-only.
var statusRank = map[Status]int{StatusOK: 0, StatusWarn: 1, StatusCritical: 2}

// rank is the position of s from best to worst (see statusRank).
func (s Status) rank() int { return statusRank[s] }

// Check names. They are part of the stable JSON output.
const (
	CheckMainRef      = "main_ref"
	CheckManifest     = "manifest"
	CheckLooseObjects = "loose_objects"
	CheckPacks        = "packs"
	CheckStaleLocks   = "stale_locks"
	CheckGCAuto       = "gc_auto"
	CheckRemote       = "remote"
	CheckSidecar      = "sidecar"
	CheckMaintenance  = "maintenance"
)

// Thresholds. `doctor --help` prints the object levels, and the exit code
// follows from all of them. Loose objects: the default auto-maintenance
// threshold of `ledgerdb serve` is the warning level. Packs: an object
// lookup searches the index of each pack in turn (LedgerDB's pack reader
// reads the indexes from disk on demand, go-git's fallback path the same
// way), so the count is a latency factor; compaction and geometric
// repacking keep it low.
const (
	LooseObjectsWarn     = 5000
	LooseObjectsCritical = 50000
	// Every write stores its objects in a small pack and compaction keeps
	// them to a few dozen; more means compaction cannot run (the repository
	// lock is held for long periods) or maintenance never ran.
	PacksWarn     = 64
	PacksCritical = 256
	// StaleLockAge matches the age after which ledgerdb writers reclaim an
	// abandoned ref lock: git holds ref locks for milliseconds.
	StaleLockAge = 30 * time.Second
	// SidecarLagWalkLimit bounds the commits walked to measure sidecar lag.
	SidecarLagWalkLimit = 100000
)

// RemoteTrackingRef is the ref refs/heads/main is compared with, and the one
// a report names when the inspector names none.
const RemoteTrackingRef = "refs/remotes/origin/main"

// objectLimit grades one count of the object database against inclusive
// warn and critical levels; hint ends the message of a count that reached
// one of them.
type objectLimit struct {
	name, noun, hint string
	warn, critical   int64
}

// The limits of the two object database checks. Read-only.
var (
	looseObjectsLimit = objectLimit{CheckLooseObjects, "loose objects", ": run `ledgerdb maintenance run`", LooseObjectsWarn, LooseObjectsCritical}
	packsLimit        = objectLimit{CheckPacks, "packs", ": every object lookup probes each pack; run `ledgerdb maintenance run`", PacksWarn, PacksCritical}
)

// grade turns count, the objects (or packs) that take bytes on disk, into
// the check of l. The size is printed in MiB with one decimal, whatever its
// magnitude. Concurrency: pure; safe from any goroutine.
func (l objectLimit) grade(count, bytes int64) Check {
	check := Check{l.name, StatusOK, fmt.Sprintf("%d %s (%.1f MiB)", count, l.noun, float64(bytes)/(1<<20))}
	switch {
	case count >= l.critical:
		check.Status = StatusCritical
	case count >= l.warn:
		check.Status = StatusWarn
	default:
		return check
	}
	check.Message += l.hint
	return check
}

// Options configures a diagnosis.
type Options struct {
	// DBPath, when not blank, enables the sidecar lag check.
	DBPath string
}

// Check is one diagnosis line.
type Check struct {
	// Name is one of the Check* names.
	Name    string
	Status  Status
	Message string
}

// MainFacts describe refs/heads/main. The CLI converts the struct to its
// JSON form, so the fields keep their names, types and order.
type MainFacts struct {
	Exists bool
	Hash   string
	// Error is set when the ref is unreadable, invalid or points to a
	// missing commit.
	Error string
}

// ManifestFacts describe db.yaml.
type ManifestFacts struct {
	Present     bool
	Layout      string
	HistoryMode string
	// Error is set when db.yaml exists but is invalid.
	Error string
}

// FormatFacts describe the format inferred from the documents tree. The CLI
// converts the struct to its JSON form, so the fields keep their names,
// types and order.
type FormatFacts struct {
	// Found is false when there is no document to infer from.
	Found       bool
	Layout      string
	HistoryMode string
	// Error is set when the documents disagree or cannot be read.
	Error string
}

// LockFile is a git lock file found in the git directory.
type LockFile struct {
	// Path is relative to the git directory, with forward slashes.
	Path    string
	ModTime time.Time
	// Age is filled by the service, from its clock.
	Age time.Duration
}

// GCAutoFacts describe the gc.auto setting of the repository config. The CLI
// converts the struct to its JSON form, so the fields keep their names,
// types and order.
type GCAutoFacts struct {
	Set   bool
	Value string
	// Error is set when the config cannot be read.
	Error string
}

// RemoteFacts compare main with its remote tracking ref.
type RemoteFacts struct {
	TrackingRef string
	// Present reports that the tracking ref exists; Hash is its commit.
	Present bool
	Hash    string
	// Ahead and Behind count the commits main has that the tracking ref
	// lacks, and the other way round.
	Ahead  int
	Behind int
	// LocalMissing reports a tracking ref without refs/heads/main.
	LocalMissing bool
	Error        string
}

// SidecarFacts describe the index sidecar relative to main.
type SidecarFacts struct {
	Path       string
	Exists     bool
	LastCommit string
	// BehindCommits is -1 when the lag could not be measured.
	BehindCommits int
	Error         string
}

// Report is the full diagnosis.
type Report struct {
	// Status is the worst status of the checks.
	Status Status
	// RepoPath is the repository the service is bound to.
	RepoPath  string
	CheckedAt time.Time
	// Checks are in a fixed order: main_ref, manifest, loose_objects, packs,
	// stale_locks, gc_auto, remote, sidecar (only with a database path),
	// maintenance.
	Checks   []Check
	Main     MainFacts
	Manifest ManifestFacts
	Format   FormatFacts
	Objects  domain.ObjectStats
	// StaleLocks are the lock files at least StaleLockAge old, sorted by
	// path; never nil.
	StaleLocks []LockFile
	GCAuto     GCAutoFacts
	Remote     RemoteFacts
	// Sidecar is nil when the diagnosis had no database path.
	Sidecar *SidecarFacts
	// Maintenance is the inspector's record itself, nil when maintenance
	// never ran.
	Maintenance *domain.MaintenanceRecord
	// MaintenanceError is set when the maintenance record is unreadable.
	MaintenanceError string
}

// Service builds diagnosis reports.
//
// Concurrency: the fields are set by NewService and never change, so
// Diagnose may run from several goroutines at once when the ports allow it.
type Service struct {
	repoPath  string
	inspector RepoInspector
	sidecar   SidecarProbe
	clock     Clock
}

// NewService builds a Service bound to the repository at repoPath, over
// ports whose inspector is bound to the same repository. A blank repoPath is
// kept as it is and refused by Diagnose. ports.Sidecar may be nil when
// Options.DBPath is never set (the sidecar check then warns that no probe is
// configured); Diagnose fails without ports.Inspector or ports.Clock.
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
// Errors: domain.ErrRepoPathRequired for a blank bound path, then "doctor:
// missing dependencies" (no composition root builds a service without its
// ports: the characterization tests pin this error), then "inspect
// repository: <cause>" wrapping the
// inspector's error when the repository cannot be inspected at all; each
// with a zero report and no later port called.
// Concurrency: see Service. The ports only read, so a diagnosis may run
// while another process writes the repository.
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
	report, err := s.gather(ctx)
	if err != nil {
		return Report{}, err
	}

	report.Checks = []Check{
		checkMainRef(report.Main),
		checkManifest(report.Manifest, report.Format),
		looseObjectsLimit.grade(report.Objects.LooseObjects, report.Objects.LooseBytes),
		packsLimit.grade(report.Objects.Packs, report.Objects.PackBytes),
		checkStaleLocks(report.StaleLocks),
		checkGCAuto(report.GCAuto),
		checkRemote(report.Remote, amendMode(report)),
	}
	if dbPath := strings.TrimSpace(opts.DBPath); dbPath != "" {
		sidecar, check := s.diagnoseSidecar(ctx, dbPath, report)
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
// stale locks among its lock files, the format of the documents and the
// comparison with the remote, in that order.
//
// Guarantees: the report names the bound path; a failing DetectFormat or
// Remote port leaves only its message in the facts; the remote facts always
// name a tracking ref.
// Errors: "inspect repository: <cause>", wrapping the inspector's error.
//
// Time: O(L·log L), plus the ports' reads | Space: O(L), with L as in
// Diagnose.
func (s *Service) gather(ctx context.Context) (Report, error) {
	facts, err := s.inspector.Inspect(ctx)
	if err != nil {
		return Report{}, fmt.Errorf("inspect repository: %w", err)
	}
	now := s.clock.Now()
	report := Report{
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
	}
	if report.Remote, err = s.inspector.Remote(ctx, facts.Main.Hash); err != nil {
		report.Remote = RemoteFacts{Error: err.Error()}
	}
	if report.Remote.TrackingRef == "" {
		report.Remote.TrackingRef = RemoteTrackingRef
	}
	return report, nil
}

// staleLocks returns the locks at least StaleLockAge old at now, with their
// age filled in (a lock from the future is fresh), sorted by path. The
// result is never nil, which the characterization tests pin.
//
// Time: O(L·log L) | Space: O(L), with L as in Diagnose.
func staleLocks(locks []LockFile, now time.Time) []LockFile {
	stale := make([]LockFile, 0)
	for _, lock := range locks {
		lock.Age = now.Sub(lock.ModTime)
		if lock.Age >= StaleLockAge {
			stale = append(stale, lock)
		}
	}
	sort.Slice(stale, func(i, j int) bool { return stale[i].Path < stale[j].Path })
	return stale
}

// shortHash cuts a commit hash to the 12 characters messages print.
func shortHash(hash string) string {
	return hash[:min(len(hash), 12)]
}

// The checks below grade one group of facts each. Every switch is a decision
// table read top to bottom: the first row whose condition holds gives the
// status and the message, so the order of the rows is the precedence the
// characterization tests pin. The rows build their message only when chosen
// (a table of values would build every message, and read a nil record). The
// checks are pure and safe from any goroutine; each costs O(m) time and
// space for a message of length m.

// checkMainRef grades refs/heads/main: unusable is critical, absent is an
// empty repository.
func checkMainRef(main MainFacts) Check {
	switch {
	case main.Error != "":
		return Check{CheckMainRef, StatusCritical, "refs/heads/main is unusable: " + main.Error}
	case !main.Exists:
		return Check{CheckMainRef, StatusOK, "no commits yet"}
	}
	return Check{CheckMainRef, StatusOK, "refs/heads/main at " + shortHash(main.Hash)}
}

// checkManifest grades db.yaml against the format of the documents: a
// manifest that contradicts the documents is critical, since writes would
// use the wrong layout. The mismatch message says "wrong layout" also when
// only the history mode differs.
func checkManifest(manifest ManifestFacts, format FormatFacts) Check {
	detected := format.Layout + "/" + format.HistoryMode
	declared := manifest.Layout + "/" + manifest.HistoryMode
	switch {
	case manifest.Error != "":
		return Check{CheckManifest, StatusCritical, "db.yaml is invalid: " + manifest.Error}
	case format.Error != "":
		return Check{CheckManifest, StatusCritical, "cannot infer the stream format from documents: " + format.Error + " (run `ledgerdb repair manifest`)"}
	case manifest.Present && format.Found && (manifest.Layout != format.Layout || manifest.HistoryMode != format.HistoryMode):
		return Check{CheckManifest, StatusCritical, fmt.Sprintf("db.yaml declares %s but documents use %s: writes would use the wrong layout", declared, detected)}
	case manifest.Present && format.Found:
		return Check{CheckManifest, StatusOK, "db.yaml " + declared + " matches the documents"}
	case manifest.Present:
		return Check{CheckManifest, StatusOK, "db.yaml " + declared + " (format not detected from documents)"}
	case format.Found:
		return Check{CheckManifest, StatusWarn, "db.yaml missing; documents use " + detected + " (run `ledgerdb repair manifest`)"}
	}
	return Check{CheckManifest, StatusWarn, "db.yaml missing and the format could not be inferred from documents"}
}

// checkStaleLocks names the stale lock files; a warning, never critical,
// since only the operator knows whether a git process still runs.
//
// Time: O(L) | Space: O(L), with L as in Diagnose.
func checkStaleLocks(stale []LockFile) Check {
	if len(stale) == 0 {
		return Check{CheckStaleLocks, StatusOK, "no stale lock files"}
	}
	names := make([]string, len(stale))
	for i, lock := range stale {
		names[i] = lock.Path
	}
	return Check{CheckStaleLocks, StatusWarn, fmt.Sprintf("%d stale lock file(s) left by a crashed git process (%s); remove them if no git process is running",
		len(stale), strings.Join(names, ", "))}
}

// checkGCAuto grades gc.auto: only a value that trims to "0" is healthy,
// because an automatic gc may start concurrently with writers.
func checkGCAuto(gcAuto GCAutoFacts) Check {
	const hint = ": git may start an automatic gc concurrently with writers; run `git config gc.auto 0`"
	switch {
	case gcAuto.Error != "":
		return Check{CheckGCAuto, StatusWarn, "cannot read the repository config: " + gcAuto.Error}
	case gcAuto.Set && strings.TrimSpace(gcAuto.Value) == "0":
		return Check{CheckGCAuto, StatusOK, "gc.auto=0 (maintenance is explicit)"}
	case !gcAuto.Set:
		return Check{CheckGCAuto, StatusWarn, "gc.auto is not set" + hint}
	}
	return Check{CheckGCAuto, StatusWarn, "gc.auto=" + gcAuto.Value + hint}
}

// checkRemote grades the comparison of main with its tracking ref. amend
// reports a repository in amend history mode, which warns even when main is
// in step: amend commits have no parent, so sync stops on every update of a
// document the remote already has.
func checkRemote(remote RemoteFacts, amend bool) Check {
	ref := remote.TrackingRef
	switch {
	case remote.Error != "":
		return Check{CheckRemote, StatusWarn, "cannot compare with " + ref + ": " + remote.Error}
	case !remote.Present:
		return Check{CheckRemote, StatusOK, "no remote tracking ref (" + ref + ")"}
	case remote.LocalMissing:
		return Check{CheckRemote, StatusWarn, "refs/heads/main is missing but " + ref + " exists: run `ledgerdb sync`"}
	case amend:
		message := "history mode amend with " + ref + ": amend commits have no parent, so sync stops on every update of a document the remote already has; use append mode for a repository that syncs"
		if remote.Ahead > 0 || remote.Behind > 0 {
			message += fmt.Sprintf(" (%d commit(s) ahead and %d behind: resolve with `ledgerdb sync --on-conflict theirs|ours`)", remote.Ahead, remote.Behind)
		}
		return Check{CheckRemote, StatusWarn, message}
	case remote.Ahead == 0 && remote.Behind == 0:
		return Check{CheckRemote, StatusOK, "in sync with " + ref}
	}
	hints := make([]string, 0, 2)
	if remote.Ahead > 0 {
		hints = append(hints, "local commits are not published")
	}
	if remote.Behind > 0 {
		hints = append(hints, "run `ledgerdb sync`")
	}
	return Check{CheckRemote, StatusWarn, fmt.Sprintf("%d commit(s) ahead and %d behind %s: %s", remote.Ahead, remote.Behind, ref, strings.Join(hints, "; "))}
}

// diagnoseSidecar compares the sidecar at dbPath with main and grades the
// lag. A sidecar that cannot be read is critical, and so is one that indexes
// history main does not have, since its queries would answer from another
// history; a sidecar that is merely behind warns.
//
// Guarantees: facts.BehindCommits is -1 unless the lag was measured; the
// history is walked only when main and the sidecar's commit both exist and
// differ.
// Errors: none; a failing probe or walk becomes the check and facts.Error.
//
// Time: O(c), plus the probe | Space: O(1), with c as in Diagnose.
func (s *Service) diagnoseSidecar(ctx context.Context, dbPath string, report Report) (SidecarFacts, Check) {
	facts := SidecarFacts{Path: dbPath, BehindCommits: -1}
	// No composition root builds a service without a probe; the
	// characterization tests pin this check.
	if s.sidecar == nil {
		facts.Error = "sidecar probe not configured"
		return facts, Check{CheckSidecar, StatusWarn, facts.Error}
	}
	head, err := s.sidecar.IndexHead(ctx, dbPath)
	if err != nil {
		facts.Error = err.Error()
		return facts, Check{CheckSidecar, StatusCritical, "cannot read the index sidecar: " + facts.Error}
	}
	facts.Exists, facts.LastCommit = head.Exists, head.LastCommit
	main := report.Main
	switch {
	case !head.Exists:
		return facts, Check{CheckSidecar, StatusWarn, "index sidecar " + dbPath + " not found: run `ledgerdb index sync`"}
	case main.Error != "":
		return facts, Check{CheckSidecar, StatusWarn, "cannot compare the sidecar with an unusable refs/heads/main"}
	case head.LastCommit == "" && !main.Exists:
		facts.BehindCommits = 0
		return facts, Check{CheckSidecar, StatusOK, "empty index for an empty repository"}
	case head.LastCommit == "":
		return facts, Check{CheckSidecar, StatusWarn, "index sidecar was never synced: run `ledgerdb index sync`"}
	case head.LastCommit == main.Hash:
		facts.BehindCommits = 0
		return facts, Check{CheckSidecar, StatusOK, "index sidecar is at main (" + shortHash(main.Hash) + ")"}
	case !main.Exists:
		return facts, Check{CheckSidecar, StatusCritical, "index sidecar points to " + shortHash(head.LastCommit) + " but the repository has no commits: rebuild it"}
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
// Errors: none; a failing walk becomes the check and facts.Error.
//
// Time: O(c) | Space: O(1), with c as in Diagnose.
func (s *Service) measureSidecarLag(ctx context.Context, mainHash string, amend bool, facts SidecarFacts) (SidecarFacts, Check) {
	lag, err := s.inspector.CommitsBehind(ctx, facts.LastCommit, mainHash, SidecarLagWalkLimit)
	switch {
	case err != nil:
		facts.Error = err.Error()
		return facts, Check{CheckSidecar, StatusWarn, "index sidecar is behind main; lag unknown: " + facts.Error}
	case lag.Found:
		facts.BehindCommits = lag.Commits
		return facts, Check{CheckSidecar, StatusWarn, fmt.Sprintf("index sidecar is %d commit(s) behind main: run `ledgerdb index sync`", lag.Commits)}
	case lag.Truncated:
		return facts, Check{CheckSidecar, StatusWarn, fmt.Sprintf("index sidecar is more than %d commits behind main: run `ledgerdb index sync`", lag.Commits)}
	case amend:
		return facts, Check{CheckSidecar, StatusWarn, "index sidecar is behind main (amend mode): run `ledgerdb index sync`"}
	case !lag.AncestorKnown:
		return facts, Check{CheckSidecar, StatusCritical, "index sidecar points to unknown commit " + shortHash(facts.LastCommit) + ": rebuild it with `ledgerdb index sync`"}
	}
	return facts, Check{CheckSidecar, StatusCritical, "index sidecar commit " + shortHash(facts.LastCommit) +
		" is not an ancestor of main (rewritten history or another repository): rebuild it"}
}

// amendMode reports whether the repository writes in amend history mode:
// db.yaml says so when it names a mode, otherwise the documents do.
func amendMode(report Report) bool {
	const amend = string(domain.HistoryModeAmend)
	if report.Manifest.Present && report.Manifest.HistoryMode != "" {
		return report.Manifest.HistoryMode == amend
	}
	return report.Format.Found && report.Format.HistoryMode == amend
}

// checkMaintenance grades the last maintenance record: an unreadable record
// or a failed run (any status but "ok") warns. Times are printed in UTC with
// second precision, whatever the zone of the record.
func checkMaintenance(record *domain.MaintenanceRecord, readErr string) Check {
	switch {
	case readErr != "":
		return Check{CheckMaintenance, StatusWarn, "cannot read the maintenance record: " + readErr}
	case record == nil:
		return Check{CheckMaintenance, StatusOK, "maintenance never ran"}
	}
	finished := record.FinishedAt.UTC().Format(time.RFC3339)
	if record.Status != domain.MaintenanceOK {
		return Check{CheckMaintenance, StatusWarn, "last maintenance run failed at " + finished + ": " + record.Error}
	}
	return Check{CheckMaintenance, StatusOK, fmt.Sprintf("last maintenance run at %s (%s): %d -> %d loose objects",
		finished, record.Strategy, record.Before.LooseObjects, record.After.LooseObjects)}
}

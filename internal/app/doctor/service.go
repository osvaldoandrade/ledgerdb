// Package doctor diagnoses the health of a LedgerDB repository: refs,
// manifest, object database growth, stale locks, git configuration, remote
// divergence, index sidecar lag and maintenance history.
package doctor

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/osvaldoandrade/ledgerdb/internal/app/paths"
)

// Status is the outcome of a check or of the whole report.
type Status string

const (
	StatusOK       Status = "ok"
	StatusWarn     Status = "warn"
	StatusCritical Status = "critical"
)

func (s Status) rank() int {
	switch s {
	case StatusCritical:
		return 2
	case StatusWarn:
		return 1
	default:
		return 0
	}
}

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

// Thresholds. Loose objects: the default auto-maintenance threshold of
// `ledgerdb serve` is the warning level. Packs: an object lookup searches the
// index of each pack in turn (LedgerDB's pack reader reads the indexes from
// disk on demand, go-git's fallback path the same way), so the count is a
// latency factor; compaction and geometric repacking keep it low.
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

// RemoteTrackingRef is compared with refs/heads/main.
const RemoteTrackingRef = "refs/remotes/origin/main"

// Options configures a diagnosis.
type Options struct {
	// DBPath enables the sidecar lag check.
	DBPath string
}

// Check is one diagnosis line.
type Check struct {
	Name    string
	Status  Status
	Message string
}

// MainFacts describe refs/heads/main.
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
	Error       string
}

// FormatFacts describe the format inferred from the documents tree.
type FormatFacts struct {
	Found       bool
	Layout      string
	HistoryMode string
	Error       string
}

// LockFile is a git lock file found in the git directory.
type LockFile struct {
	// Path is relative to the git directory, with forward slashes.
	Path    string
	ModTime time.Time
	// Age is filled by the service.
	Age time.Duration
}

// GCAutoFacts describe the gc.auto setting of the repository config.
type GCAutoFacts struct {
	Set   bool
	Value string
	Error string
}

// RemoteFacts compare main with its remote tracking ref.
type RemoteFacts struct {
	TrackingRef  string
	Present      bool
	Hash         string
	Ahead        int
	Behind       int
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
	Status      Status
	RepoPath    string
	CheckedAt   time.Time
	Checks      []Check
	Main        MainFacts
	Manifest    ManifestFacts
	Format      FormatFacts
	Objects     maintenance.ObjectStats
	StaleLocks  []LockFile
	GCAuto      GCAutoFacts
	Remote      RemoteFacts
	Sidecar     *SidecarFacts
	Maintenance *maintenance.Record
	// MaintenanceError is set when the maintenance record is unreadable.
	MaintenanceError string
}

// Service builds diagnosis reports.
type Service struct {
	inspector RepoInspector
	sidecar   SidecarProbe
	clock     Clock
}

// NewService builds a Service. sidecar may be nil when DBPath is never used.
func NewService(inspector RepoInspector, sidecar SidecarProbe, clock Clock) *Service {
	return &Service{inspector: inspector, sidecar: sidecar, clock: clock}
}

// Diagnose inspects repoPath. It only fails when the repository cannot be
// inspected at all; every other problem becomes a check.
func (s *Service) Diagnose(ctx context.Context, repoPath string, opts Options) (Report, error) {
	absRepoPath, err := paths.NormalizeRepoPath(repoPath)
	if err != nil {
		return Report{}, err
	}
	if s.inspector == nil || s.clock == nil {
		return Report{}, errors.New("doctor: missing dependencies")
	}
	facts, err := s.inspector.Inspect(ctx, absRepoPath)
	if err != nil {
		return Report{}, fmt.Errorf("inspect repository: %w", err)
	}
	now := s.clock.Now()
	report := Report{
		RepoPath:         absRepoPath,
		CheckedAt:        now,
		Main:             facts.Main,
		Manifest:         facts.Manifest,
		Objects:          facts.Objects,
		GCAuto:           facts.GCAuto,
		Maintenance:      facts.Maintenance,
		MaintenanceError: facts.MaintenanceError,
		StaleLocks:       staleLocks(facts.LockFiles, now),
	}

	report.Format, err = s.inspector.DetectFormat(ctx, absRepoPath)
	if err != nil {
		report.Format = FormatFacts{Error: err.Error()}
	}
	report.Remote, err = s.inspector.Remote(ctx, absRepoPath, facts.Main.Hash)
	if err != nil {
		report.Remote = RemoteFacts{TrackingRef: RemoteTrackingRef, Error: err.Error()}
	}
	if report.Remote.TrackingRef == "" {
		report.Remote.TrackingRef = RemoteTrackingRef
	}

	report.Checks = []Check{
		checkMainRef(report.Main),
		checkManifest(report.Manifest, report.Format),
		checkLooseObjects(report.Objects),
		checkPacks(report.Objects),
		checkStaleLocks(report.StaleLocks),
		checkGCAuto(report.GCAuto),
		checkRemote(report.Remote, effectiveHistoryMode(report)),
	}
	if dbPath := strings.TrimSpace(opts.DBPath); dbPath != "" {
		sidecar, check := s.diagnoseSidecar(ctx, absRepoPath, dbPath, report)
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

func shortHash(hash string) string {
	if len(hash) > 12 {
		return hash[:12]
	}
	return hash
}

func mib(bytes int64) string {
	return fmt.Sprintf("%.1f MiB", float64(bytes)/(1<<20))
}

func checkMainRef(main MainFacts) Check {
	check := Check{Name: CheckMainRef, Status: StatusOK}
	switch {
	case main.Error != "":
		check.Status = StatusCritical
		check.Message = "refs/heads/main is unusable: " + main.Error
	case !main.Exists:
		check.Message = "no commits yet"
	default:
		check.Message = "refs/heads/main at " + shortHash(main.Hash)
	}
	return check
}

func checkManifest(manifest ManifestFacts, format FormatFacts) Check {
	check := Check{Name: CheckManifest, Status: StatusOK}
	detected := format.Layout + "/" + format.HistoryMode
	declared := manifest.Layout + "/" + manifest.HistoryMode
	switch {
	case manifest.Error != "":
		check.Status = StatusCritical
		check.Message = "db.yaml is invalid: " + manifest.Error
	case format.Error != "":
		check.Status = StatusCritical
		check.Message = "cannot infer the stream format from documents: " + format.Error + " (run `ledgerdb repair manifest`)"
	case manifest.Present && format.Found && (manifest.Layout != format.Layout || manifest.HistoryMode != format.HistoryMode):
		check.Status = StatusCritical
		check.Message = fmt.Sprintf("db.yaml declares %s but documents use %s: writes would use the wrong layout", declared, detected)
	case manifest.Present && format.Found:
		check.Message = "db.yaml " + declared + " matches the documents"
	case manifest.Present:
		check.Message = "db.yaml " + declared + " (format not detected from documents)"
	case format.Found:
		check.Status = StatusWarn
		check.Message = "db.yaml missing; documents use " + detected + " (run `ledgerdb repair manifest`)"
	default:
		check.Status = StatusWarn
		check.Message = "db.yaml missing and the format could not be inferred from documents"
	}
	return check
}

func checkLooseObjects(stats maintenance.ObjectStats) Check {
	check := Check{Name: CheckLooseObjects, Status: StatusOK}
	summary := fmt.Sprintf("%d loose objects (%s)", stats.LooseObjects, mib(stats.LooseBytes))
	switch {
	case stats.LooseObjects >= LooseObjectsCritical:
		check.Status = StatusCritical
		check.Message = summary + ": run `ledgerdb maintenance run`"
	case stats.LooseObjects >= LooseObjectsWarn:
		check.Status = StatusWarn
		check.Message = summary + ": run `ledgerdb maintenance run`"
	default:
		check.Message = summary
	}
	return check
}

func checkPacks(stats maintenance.ObjectStats) Check {
	check := Check{Name: CheckPacks, Status: StatusOK}
	summary := fmt.Sprintf("%d packs (%s)", stats.Packs, mib(stats.PackBytes))
	switch {
	case stats.Packs >= PacksCritical:
		check.Status = StatusCritical
		check.Message = summary + ": every object lookup probes each pack; run `ledgerdb maintenance run`"
	case stats.Packs >= PacksWarn:
		check.Status = StatusWarn
		check.Message = summary + ": every object lookup probes each pack; run `ledgerdb maintenance run`"
	default:
		check.Message = summary
	}
	return check
}

func checkStaleLocks(stale []LockFile) Check {
	check := Check{Name: CheckStaleLocks, Status: StatusOK, Message: "no stale lock files"}
	if len(stale) == 0 {
		return check
	}
	names := make([]string, 0, len(stale))
	for _, lock := range stale {
		names = append(names, lock.Path)
	}
	check.Status = StatusWarn
	check.Message = fmt.Sprintf("%d stale lock file(s) left by a crashed git process (%s); remove them if no git process is running",
		len(stale), strings.Join(names, ", "))
	return check
}

func checkGCAuto(gcAuto GCAutoFacts) Check {
	check := Check{Name: CheckGCAuto, Status: StatusOK}
	switch {
	case gcAuto.Error != "":
		check.Status = StatusWarn
		check.Message = "cannot read the repository config: " + gcAuto.Error
	case gcAuto.Set && strings.TrimSpace(gcAuto.Value) == "0":
		check.Message = "gc.auto=0 (maintenance is explicit)"
	case !gcAuto.Set:
		check.Status = StatusWarn
		check.Message = "gc.auto is not set: git may start an automatic gc concurrently with writers; run `git config gc.auto 0`"
	default:
		check.Status = StatusWarn
		check.Message = "gc.auto=" + gcAuto.Value + ": git may start an automatic gc concurrently with writers; run `git config gc.auto 0`"
	}
	return check
}

func checkRemote(remote RemoteFacts, historyMode string) Check {
	check := Check{Name: CheckRemote, Status: StatusOK}
	switch {
	case remote.Error != "":
		check.Status = StatusWarn
		check.Message = "cannot compare with " + remote.TrackingRef + ": " + remote.Error
	case !remote.Present:
		check.Message = "no remote tracking ref (" + remote.TrackingRef + ")"
	case remote.LocalMissing:
		check.Status = StatusWarn
		check.Message = "refs/heads/main is missing but " + remote.TrackingRef + " exists: run `ledgerdb sync`"
	case historyMode == "amend":
		// Amend commits have no parent: sync stops on every update of a
		// document the remote already has, even when main is in step now.
		check.Status = StatusWarn
		check.Message = "history mode amend with " + remote.TrackingRef + ": amend commits have no parent, so sync stops on every update of a document the remote already has; use append mode for a repository that syncs"
		if remote.Ahead > 0 || remote.Behind > 0 {
			check.Message += fmt.Sprintf(" (%d commit(s) ahead and %d behind: resolve with `ledgerdb sync --on-conflict theirs|ours`)", remote.Ahead, remote.Behind)
		}
	case remote.Ahead == 0 && remote.Behind == 0:
		check.Message = "in sync with " + remote.TrackingRef
	default:
		check.Status = StatusWarn
		hints := make([]string, 0, 2)
		if remote.Ahead > 0 {
			hints = append(hints, "local commits are not published")
		}
		if remote.Behind > 0 {
			hints = append(hints, "run `ledgerdb sync`")
		}
		check.Message = fmt.Sprintf("%d commit(s) ahead and %d behind %s: %s", remote.Ahead, remote.Behind,
			remote.TrackingRef, strings.Join(hints, "; "))
	}
	return check
}

func (s *Service) diagnoseSidecar(ctx context.Context, repoPath, dbPath string, report Report) (SidecarFacts, Check) {
	facts := SidecarFacts{Path: dbPath, BehindCommits: -1}
	check := Check{Name: CheckSidecar, Status: StatusOK}
	if s.sidecar == nil {
		facts.Error = "sidecar probe not configured"
		check.Status = StatusWarn
		check.Message = facts.Error
		return facts, check
	}
	head, err := s.sidecar.IndexHead(ctx, dbPath)
	if err != nil {
		facts.Error = err.Error()
		check.Status = StatusCritical
		check.Message = "cannot read the index sidecar: " + facts.Error
		return facts, check
	}
	facts.Exists = head.Exists
	facts.LastCommit = head.LastCommit
	main := report.Main
	switch {
	case !head.Exists:
		check.Status = StatusWarn
		check.Message = "index sidecar " + dbPath + " not found: run `ledgerdb index sync`"
	case main.Error != "":
		check.Status = StatusWarn
		check.Message = "cannot compare the sidecar with an unusable refs/heads/main"
	case head.LastCommit == "" && !main.Exists:
		facts.BehindCommits = 0
		check.Message = "empty index for an empty repository"
	case head.LastCommit == "":
		check.Status = StatusWarn
		check.Message = "index sidecar was never synced: run `ledgerdb index sync`"
	case head.LastCommit == main.Hash:
		facts.BehindCommits = 0
		check.Message = "index sidecar is at main (" + shortHash(main.Hash) + ")"
	case !main.Exists:
		check.Status = StatusCritical
		check.Message = "index sidecar points to " + shortHash(head.LastCommit) + " but the repository has no commits: rebuild it"
	default:
		s.measureSidecarLag(ctx, repoPath, main.Hash, report, &facts, &check)
	}
	return facts, check
}

func (s *Service) measureSidecarLag(ctx context.Context, repoPath, mainHash string, report Report, facts *SidecarFacts, check *Check) {
	lag, err := s.inspector.CommitsBehind(ctx, repoPath, facts.LastCommit, mainHash, SidecarLagWalkLimit)
	switch {
	case err != nil:
		facts.Error = err.Error()
		check.Status = StatusWarn
		check.Message = "index sidecar is behind main; lag unknown: " + facts.Error
	case lag.Found:
		facts.BehindCommits = lag.Commits
		check.Status = StatusWarn
		check.Message = fmt.Sprintf("index sidecar is %d commit(s) behind main: run `ledgerdb index sync`", lag.Commits)
	case lag.Truncated:
		check.Status = StatusWarn
		check.Message = fmt.Sprintf("index sidecar is more than %d commits behind main: run `ledgerdb index sync`", lag.Commits)
	case effectiveHistoryMode(report) == "amend":
		// Amend-mode commits have no parents; the next sync rebuilds.
		check.Status = StatusWarn
		check.Message = "index sidecar is behind main (amend mode): run `ledgerdb index sync`"
	case !lag.AncestorKnown:
		check.Status = StatusCritical
		check.Message = "index sidecar points to unknown commit " + shortHash(facts.LastCommit) + ": rebuild it with `ledgerdb index sync`"
	default:
		check.Status = StatusCritical
		check.Message = "index sidecar commit " + shortHash(facts.LastCommit) +
			" is not an ancestor of main (rewritten history or another repository): rebuild it"
	}
}

func effectiveHistoryMode(report Report) string {
	if report.Manifest.Present && report.Manifest.HistoryMode != "" {
		return report.Manifest.HistoryMode
	}
	if report.Format.Found {
		return report.Format.HistoryMode
	}
	return ""
}

func checkMaintenance(record *maintenance.Record, readErr string) Check {
	check := Check{Name: CheckMaintenance, Status: StatusOK}
	switch {
	case readErr != "":
		check.Status = StatusWarn
		check.Message = "cannot read the maintenance record: " + readErr
	case record == nil:
		check.Message = "maintenance never ran"
	case record.Status != maintenance.RunOK:
		check.Status = StatusWarn
		check.Message = "last maintenance run failed at " + record.FinishedAt.UTC().Format(time.RFC3339) + ": " + record.Error
	default:
		check.Message = fmt.Sprintf("last maintenance run at %s (%s): %d -> %d loose objects",
			record.FinishedAt.UTC().Format(time.RFC3339), record.Strategy, record.Before.LooseObjects, record.After.LooseObjects)
	}
	return check
}

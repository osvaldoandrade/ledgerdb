package doctor

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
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
	// StaleLockAge is the age after which ledgerdb writers reclaim an
	// abandoned ref lock (domain.StaleRefLockAge, the one value both read):
	// git holds ref locks for milliseconds.
	StaleLockAge = domain.StaleRefLockAge
	// SidecarLagWalkLimit bounds the commits walked to measure sidecar lag.
	SidecarLagWalkLimit = 100000
)

// objectLimit grades one count of the object database against inclusive
// warn and critical levels; why, then the hint of RemedyMaintenanceRun, end
// the message of a count that reached one of them. why is part of a format
// (advise) and holds no verb.
type objectLimit struct {
	name, noun, why string
	warn, critical  int64
}

// The limits of the two object database checks. Read-only.
var (
	looseObjectsLimit = objectLimit{CheckLooseObjects, "loose objects", ": ", LooseObjectsWarn, LooseObjectsCritical}
	packsLimit        = objectLimit{CheckPacks, "packs", ": every object lookup probes each pack; ", PacksWarn, PacksCritical}
)

// grade turns count, the objects (or packs) that take bytes on disk, into
// the check of l. The size is printed in MiB with one decimal, whatever its
// magnitude. Concurrency: pure; safe from any goroutine.
func (l objectLimit) grade(count, bytes int64) Check {
	size := fmt.Sprintf("%d %s (%.1f MiB)", count, l.noun, float64(bytes)/(1<<20))
	switch {
	case count >= l.critical:
		return advise(l.name, StatusCritical, RemedyMaintenanceRun, "%s"+l.why+"%s", size)
	case count >= l.warn:
		return advise(l.name, StatusWarn, RemedyMaintenanceRun, "%s"+l.why+"%s", size)
	}
	return Check{l.name, StatusOK, size, RemedyNone}
}

// consistent is the verdict on db.yaml against the format of the documents
// (Report.Consistent): nil when db.yaml is missing or invalid or the
// documents settle no format, else whether both name the same layout and
// history mode. Concurrency: pure; safe from any goroutine.
//
// Why a pointer: the JSON of `doctor` leaves the verdict out when there is
// nothing to compare, and a driver hands this value to its encoder as it
// is.
func consistent(manifest ManifestFacts, format FormatFacts) *bool {
	if !manifest.Present || manifest.Error != "" || !format.Found {
		return nil
	}
	same := manifest.Layout == format.Layout && manifest.HistoryMode == format.HistoryMode
	return &same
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

// checkMainRef grades refs/heads/main: unusable is critical, absent is an
// empty repository.
func checkMainRef(main MainFacts) Check {
	switch {
	case main.Error != "":
		return Check{CheckMainRef, StatusCritical, "refs/heads/main is unusable: " + main.Error, RemedyNone}
	case !main.Exists:
		return Check{CheckMainRef, StatusOK, "no commits yet", RemedyNone}
	}
	return Check{CheckMainRef, StatusOK, "refs/heads/main at " + domain.ShortHash(main.Hash), RemedyNone}
}

// checkManifest grades db.yaml against the format of the documents, with the
// verdict of consistent: a manifest that contradicts the documents is
// critical, since writes would use the wrong layout. The mismatch message
// says "wrong layout" also when only the history mode differs.
//
// A format that cannot be inferred is critical either way; the repair is
// advised unless unreadable says the documents could not be read at all (an
// I/O error of the format port): `repair manifest` settles documents that
// disagree, not a tree it cannot read.
func checkManifest(manifest ManifestFacts, format FormatFacts, verdict *bool, unreadable bool) Check {
	detected := format.Layout + "/" + format.HistoryMode
	declared := manifest.Layout + "/" + manifest.HistoryMode
	switch {
	case manifest.Error != "":
		return Check{CheckManifest, StatusCritical, "db.yaml is invalid: " + manifest.Error, RemedyNone}
	case format.Error != "" && unreadable:
		return Check{CheckManifest, StatusCritical, "cannot infer the stream format from documents: " + format.Error, RemedyNone}
	case format.Error != "":
		return advise(CheckManifest, StatusCritical, RemedyRepairManifest, "cannot infer the stream format from documents: %s (%s)", format.Error)
	case verdict != nil && !*verdict:
		return Check{CheckManifest, StatusCritical, fmt.Sprintf("db.yaml declares %s but documents use %s: writes would use the wrong layout", declared, detected), RemedyNone}
	case verdict != nil:
		return Check{CheckManifest, StatusOK, "db.yaml " + declared + " matches the documents", RemedyNone}
	case manifest.Present:
		return Check{CheckManifest, StatusOK, "db.yaml " + declared + " (format not detected from documents)", RemedyNone}
	case format.Found:
		return advise(CheckManifest, StatusWarn, RemedyRepairManifest, "db.yaml missing; documents use %s (%s)", detected)
	}
	return Check{CheckManifest, StatusWarn, "db.yaml missing and the format could not be inferred from documents", RemedyNone}
}

// checkStaleLocks names the stale lock files; a warning, never critical,
// since only the operator knows whether a git process still runs.
//
// Time: O(L) | Space: O(L), with L as in Diagnose.
func checkStaleLocks(stale []LockFile) Check {
	if len(stale) == 0 {
		return Check{CheckStaleLocks, StatusOK, "no stale lock files", RemedyNone}
	}
	names := make([]string, len(stale))
	for i, lock := range stale {
		names[i] = lock.Path
	}
	return advise(CheckStaleLocks, StatusWarn, RemedyRemoveStaleLocks,
		"%d stale lock file(s) left by a crashed git process (%s); %s", len(stale), strings.Join(names, ", "))
}

// checkGCAuto grades gc.auto: only a value that trims to "0" is healthy,
// because an automatic gc may start concurrently with writers.
func checkGCAuto(gcAuto GCAutoFacts) Check {
	const why = ": git may start an automatic gc concurrently with writers; "
	switch {
	case gcAuto.Error != "":
		return Check{CheckGCAuto, StatusWarn, "cannot read the repository config: " + gcAuto.Error, RemedyNone}
	case gcAuto.Set && strings.TrimSpace(gcAuto.Value) == "0":
		return Check{CheckGCAuto, StatusOK, "gc.auto=0 (maintenance is explicit)", RemedyNone}
	case !gcAuto.Set:
		return advise(CheckGCAuto, StatusWarn, RemedyDisableGCAuto, "gc.auto is not set"+why+"%s")
	}
	return advise(CheckGCAuto, StatusWarn, RemedyDisableGCAuto, "gc.auto=%s"+why+"%s", gcAuto.Value)
}

// checkRemote grades the comparison of main with its tracking ref. amend
// reports a repository in amend history mode, which warns even when main is
// in step: amend commits have no parent, so sync stops on every update of a
// document the remote already has.
//
// The remedy of a diverged amend repository is RemedySyncResolve, though
// its message advises append mode first. Main that is only ahead has none:
// its message says what is wrong ("local commits are not published")
// without a command.
func checkRemote(remote RemoteFacts, amend bool) Check {
	ref := remote.TrackingRef
	distance := fmt.Sprintf("%d commit(s) ahead and %d behind", remote.Ahead, remote.Behind)
	switch {
	case remote.Error != "":
		return Check{CheckRemote, StatusWarn, "cannot compare with " + ref + ": " + remote.Error, RemedyNone}
	case !remote.Present:
		return Check{CheckRemote, StatusOK, "no remote tracking ref (" + ref + ")", RemedyNone}
	case remote.LocalMissing:
		return advise(CheckRemote, StatusWarn, RemedySync, "refs/heads/main is missing but %s exists: %s", ref)
	case amend:
		mode := advise(CheckRemote, StatusWarn, RemedyAppendMode,
			"history mode amend with %s: amend commits have no parent, so sync stops on every update of a document the remote already has; %s", ref)
		if remote.Ahead > 0 || remote.Behind > 0 {
			return advise(CheckRemote, StatusWarn, RemedySyncResolve, "%s (%s: %s)", mode.Message, distance)
		}
		return mode
	case remote.Ahead == 0 && remote.Behind == 0:
		return Check{CheckRemote, StatusOK, "in sync with " + ref, RemedyNone}
	}
	diverged := distance + " " + ref + ": "
	if remote.Ahead > 0 {
		diverged += "local commits are not published"
	}
	if remote.Behind <= 0 {
		return Check{CheckRemote, StatusWarn, diverged, RemedyNone}
	}
	if remote.Ahead > 0 {
		diverged += "; "
	}
	return advise(CheckRemote, StatusWarn, RemedySync, "%s%s", diverged)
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
		return Check{CheckMaintenance, StatusWarn, "cannot read the maintenance record: " + readErr, RemedyNone}
	case record == nil:
		return Check{CheckMaintenance, StatusOK, "maintenance never ran", RemedyNone}
	}
	finished := record.FinishedAt.UTC().Format(time.RFC3339)
	if record.Status != domain.MaintenanceOK {
		return Check{CheckMaintenance, StatusWarn, "last maintenance run failed at " + finished + ": " + record.Error, RemedyNone}
	}
	return Check{CheckMaintenance, StatusOK, fmt.Sprintf("last maintenance run at %s (%s): %d -> %d loose objects",
		finished, record.Strategy, record.Before.LooseObjects, record.After.LooseObjects), RemedyNone}
}

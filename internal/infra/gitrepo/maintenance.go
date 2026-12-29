package gitrepo

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Repack strategies reported by Maintainer.Repack. The maintenance record,
// which other tools read, stores them: they never change.
const (
	// RepackGeometric merges packs so each is at least twice the size of the
	// next (git >= 2.33). Loose objects, reachable or not, are rolled into the
	// new pack, so nothing stays loose and nothing is deleted.
	RepackGeometric = "geometric"
	// RepackIncremental packs reachable loose objects into a new pack (older
	// git); unreachable loose objects are left for prune.
	RepackIncremental = "incremental"
	// RepackFullCruft rewrites everything reachable into one pack and keeps
	// recently unreachable objects in a cruft pack (git >= 2.37).
	RepackFullCruft = "full-cruft"
	// RepackFull rewrites everything reachable into one pack and loosens
	// recently unreachable objects (older git).
	RepackFull = "full"
)

// maxFsckOutput caps the git output a fsck report or a git error carries
// (8 KiB): fsck of a damaged repository can name every broken object.
const maxFsckOutput = 8 << 10

// Maintainer implements maintenance.RepoMaintainer, the git plumbing of
// `ledgerdb maintenance run`, for the repository at repoPath. It shells out
// to the git CLI because go-git cannot repack or prune.
//
// Invariants: rt is never nil; repoPath is used as given, as a Store uses
// its path (the path the driver resolved).
// Concurrency: a Maintainer never changes after NewMaintainer and its
// methods may be called from any goroutine. As the port requires, every
// method but LockExclusive, ReadRecord and WriteRecord runs while its
// caller holds the lock LockExclusive returned: repack and prune delete
// files that concurrent writers and readers could still use.
type Maintainer struct {
	// rt holds the handles LockExclusive takes, the git version Repack
	// reads and the hooks the deletions honor.
	rt *Runtime
	// repoPath is the repository every method works on.
	repoPath string
}

// NewMaintainer returns the git maintenance adapter of rt for the
// repository at repoPath, which shares the handle of the stores of rt bound
// to the same path.
//
// Time: O(1) | Space: O(1).
func (rt *Runtime) NewMaintainer(repoPath string) *Maintainer {
	return &Maintainer{rt: rt, repoPath: repoPath}
}

// maintenanceLock is what LockExclusive returns: the exclusive repository
// lock and the runtime's handle of the repository, held together.
//
// Concurrency: Unlock may be called from any goroutine, any number of
// times; once makes the first call the only one that releases.
type maintenanceLock struct {
	once    sync.Once
	lock    *RepoLock
	release func()
}

// Unlock releases the handle, then the repository lock (the reverse of the
// order LockExclusive took them in), and returns the lock's error. Only the
// first call releases anything; every later one returns nil.
//
// Time: O(1) | Space: O(1): an unlock and a close of the lock file.
func (l *maintenanceLock) Unlock() error {
	var err error
	l.once.Do(func() {
		l.release()
		err = l.lock.Unlock()
	})
	return err
}

// LockExclusive takes the cross-process lock of the repository of m
// exclusively and then the go-git handle of the runtime, and holds both
// until Unlock. The handle keeps readers in this process (Go SDK goroutines)
// from reading a pack that repack is about to delete; the order (file lock
// first, handle second) matches writers, so the two locks cannot deadlock.
//
// Guarantees: the pack files the handle keeps open are closed, so that
// Windows lets repack and prune replace them; nothing is created in a path
// that is not a repository, since requireGitDir runs before the lock file is
// opened.
// Errors: requireGitDir's; domain.ErrRepoBusy itself when writers keep the
// lock past timeout; ctx.Err() itself when ctx ends first; "open repository
// lock: <cause>" and "lock repository: <cause>"; the handle cache's "open
// git repo: <cause>", after which the lock is released again.
// Concurrency: until Unlock, blocks the LedgerDB writers of the repository
// in every process and every operation of the runtime on it.
//
// Time: O(1) | Space: O(1), plus the wait for the lock, at most timeout.
func (m *Maintainer) LockExclusive(ctx context.Context, timeout time.Duration) (maintenanceapp.Unlocker, error) {
	if _, err := requireGitDir(m.repoPath); err != nil {
		return nil, err
	}
	lock, err := LockRepoExclusive(ctx, m.repoPath, timeout)
	if err != nil {
		return nil, err
	}
	repo, release, err := m.rt.acquireRepo(m.repoPath)
	if err != nil {
		_ = lock.Unlock()
		return nil, err
	}
	// Repack and prune replace packfiles; open descriptors would keep
	// Windows from deleting them.
	closePackDescriptors(repo)
	return &maintenanceLock{lock: lock, release: release}, nil
}

// ObjectStats counts the loose objects and pack files of the repository of
// m on disk, without git; see objectStats.
//
// Errors: requireGitDir's; objectStats'.
//
// Time: O(n) | Space: O(d), with n and d as in objectStats.
func (m *Maintainer) ObjectStats(ctx context.Context) (domain.ObjectStats, error) {
	gitDir, err := requireGitDir(m.repoPath)
	if err != nil {
		return domain.ObjectStats{}, err
	}
	return objectStats(ctx, gitDir)
}

// PackRefs moves the loose refs of the repository of m into packed-refs
// (git pack-refs --all).
//
// Errors: runRepoGit's.
//
// Time: O(r) | Space: O(r), in git, where r is the number of refs.
func (m *Maintainer) PackRefs(ctx context.Context) error {
	_, err := runRepoGit(ctx, m.repoPath, "pack-refs", "--all")
	return err
}

// ExpireReflogs drops the reflog entries older than expire, a date git
// reads (git reflog expire --all).
//
// Errors: runRepoGit's.
//
// Time: O(e) | Space: O(e), in git, where e is the number of reflog entries.
func (m *Maintainer) ExpireReflogs(ctx context.Context, expire string) error {
	_, err := runRepoGit(ctx, m.repoPath, "reflog", "expire", "--expire="+expire, "--all")
	return err
}

// Repack packs the loose objects of the repository of m with the
// strategy repackPlan picks for the installed git, and returns that
// strategy, also when git fails to repack.
//
// Errors: detectGitVersion's, with no strategy; then runRepoGit's.
//
// Time: O(o) | Space: O(o), in git, where o is the number of objects it
// writes: the loose ones and those of the packs it merges, every reachable
// object for a full repack.
func (m *Maintainer) Repack(ctx context.Context, full bool, unreachableExpire string) (string, error) {
	version, err := m.rt.detectGitVersion(ctx)
	if err != nil {
		return "", err
	}
	strategy, args := repackPlan(version, full, unreachableExpire)
	if _, err := runRepoGit(ctx, m.repoPath, args...); err != nil {
		return strategy, err
	}
	return strategy, nil
}

// RemoveOrphanPacks deletes the pack files without an index and the indexes
// without a pack file that were last modified more than minAge ago; see
// removeOrphanPacks.
//
// Errors: requireGitDir's; ctx.Err() itself; removeOrphanPacks'.
//
// Time: O(n) | Space: O(n), with n as in removeOrphanPacks.
func (m *Maintainer) RemoveOrphanPacks(ctx context.Context, minAge time.Duration) (int, error) {
	gitDir, err := requireGitDir(m.repoPath)
	if err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return m.rt.removeOrphanPacks(filepath.Join(gitDir, "objects", "pack"), time.Now().Add(-minAge))
}

// orphanKinds are the files removeOrphanPacks deletes when the counterpart
// file of their pack is missing, with the companion files of the same pack
// it deletes after them. Read-only.
var orphanKinds = map[string]struct {
	counterpart string
	companions  []string
}{
	".pack": {".idx", []string{".rev", ".bitmap", ".mtimes", ".promisor"}},
	".idx":  {".pack", []string{".rev", ".bitmap", ".mtimes"}},
}

// removeOrphanPacks deletes the files packs left under packDir without their
// counterpart and last modified before cutoff: every pack-<40 hex>.pack that
// has no .idx, and every pack-<40 hex>.idx that has no .pack, each with the
// companion files of its pack (orphanKinds). It returns how many pack files
// and indexes it deleted.
//
// No reader uses one without the other (git and packread list packs by their
// index and skip an index whose pack file is missing; go-git handles skip a
// pack file without its index, see stableFileInfos), and neither git repack
// nor compaction lists them, so nothing else ever deletes them. Compactions
// leave them behind on Windows: a reader that has the index of a merged pack
// open keeps it from being deleted with its pack file, and earlier versions
// deleted the index of a pack file another process had open.
//
// A recent one may belong to a pack that is still being written. git renames
// a new pack file into place before its index, while ledgerdb (packwrite,
// compaction) and go-git (fetch, which takes no repository lock) publish the
// index first, so a fresh index without its pack file can be a write in
// progress. The age floor (OrphanPackExpire, an hour) is what makes deleting
// them safe: writers publish both files of a pack within moments of writing
// them. A pack with a .keep file is left alone whatever its age: git creates
// the .keep of a pack it receives (fetch, push) before it renames the pack
// file into place, and deletes it once the refs point into the pack.
//
// Guarantees: a pack whose two files are both present is never touched, nor
// is anything that is not a regular file; a counterpart renamed into place
// after the listing is seen (each candidate is checked again just before it
// is deleted).
// Errors: "read pack directory: <cause>"; a missing directory deletes
// nothing and is not an error, nor is a file that cannot be deleted: it is
// left for the next run.
// Concurrency: runs under the exclusive repository lock, like every deletion
// of maintenance; the age floor protects the writers that take no lock.
//
// Time: O(n) | Space: O(n), where n is the number of entries in packDir: one
// listing, a set of the names, and two stats per candidate.
func (rt *Runtime) removeOrphanPacks(packDir string, cutoff time.Time) (int, error) {
	entries, err := os.ReadDir(packDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, fmt.Errorf("read pack directory: %w", err)
	}
	names := make(map[string]bool, len(entries))
	for _, entry := range entries {
		names[entry.Name()] = true
	}
	removed := 0
	for _, entry := range entries {
		ext := filepath.Ext(entry.Name())
		name := strings.TrimSuffix(entry.Name(), ext)
		kind, ok := orphanKinds[ext]
		if !ok || !isPackBaseName(name) || names[name+kind.counterpart] || names[name+".keep"] {
			continue
		}
		info, err := entry.Info()
		if err != nil || !info.Mode().IsRegular() || !info.ModTime().Before(cutoff) {
			continue // removed since the listing, not a file, or recent
		}
		base := filepath.Join(packDir, name)
		// The counterpart may have been renamed into place since the listing.
		if _, err := os.Lstat(base + kind.counterpart); !errors.Is(err, os.ErrNotExist) {
			continue
		}
		if rt.removeLeftover(base, ext, kind.companions) {
			removed++
		}
	}
	return removed, nil
}

// removeLeftover deletes base+ext, then the companion files of its pack, and
// reports whether it deleted base+ext. When that file cannot be deleted (on
// Windows, another process has it open), nothing else is: the next
// maintenance run finds the same leftover and tries again. A companion that
// is absent or cannot be deleted is passed over.
//
// Why the chmod on Windows: it refuses to delete a read-only file, and git
// writes the files of a pack read-only.
//
// Time: O(c) | Space: O(c), where c is len(companions).
func (rt *Runtime) removeLeftover(base, ext string, companions []string) bool {
	for i, e := range append([]string{ext}, companions...) {
		path := base + e
		if runtime.GOOS == "windows" {
			_ = os.Chmod(path, 0o644)
		}
		if err := rt.removePackFile(path); err != nil && i == 0 {
			return false
		}
	}
	return true
}

// PruneLoose deletes the unreachable loose objects older than expire, a date
// git reads (git prune --expire).
//
// Errors: runRepoGit's.
//
// Time: O(o) | Space: O(o), in git, where o is the number of objects: git
// marks every reachable one before it deletes the loose ones it did not
// reach.
func (m *Maintainer) PruneLoose(ctx context.Context, expire string) error {
	_, err := runRepoGit(ctx, m.repoPath, "prune", "--expire="+expire)
	return err
}

// CheckConnectivity runs `git fsck --connectivity-only`. Problems are
// reported in the result, not as an error; an error means fsck could not run.
//
// Guarantees: OK is true only when fsck exited with 0; Output is git's
// output as runRepoGit joins it, cut at maxFsckOutput.
// Errors: runRepoGit's, but for git's non-zero exit, which is the report's
// OK false.
//
// Time: O(o) | Space: O(o), in git, where o is the number of reachable
// objects.
func (m *Maintainer) CheckConnectivity(ctx context.Context) (maintenanceapp.FsckReport, error) {
	output, err := runRepoGit(ctx, m.repoPath, "fsck", "--connectivity-only", "--no-dangling", "--no-progress")
	report := maintenanceapp.FsckReport{OK: err == nil, Output: truncateOutput(output, maxFsckOutput)}
	var exitErr *exec.ExitError
	if err != nil && !errors.As(err, &exitErr) {
		return report, err
	}
	return report, nil
}

// objectStatsFile is domain.ObjectStats as the maintenance record
// stores it. Its fields match ObjectStats one for one, in the same order, so
// the two convert into each other.
type objectStatsFile struct {
	LooseObjects int64 `json:"loose_objects"`
	LooseBytes   int64 `json:"loose_bytes"`
	Packs        int64 `json:"packs"`
	PackBytes    int64 `json:"pack_bytes"`
	IdxBytes     int64 `json:"idx_bytes"`
	// Absent from records written before pending objects were tracked.
	PendingObjects int64 `json:"pending_objects,omitempty"`
}

// fsckRecordFile is the "fsck" member of the record, present only when the
// connectivity check ran.
type fsckRecordFile struct {
	OK bool `json:"ok"`
}

// maintenanceRecordJSON is the on-disk format of MaintenanceRecordFile.
// Fields are only ever added, so other tools can read it; the names and the
// order of the keys are pinned by TestCharacterizationMaintenanceRecordBytes.
type maintenanceRecordJSON struct {
	Version       int             `json:"version"`
	Status        string          `json:"status"`
	Error         string          `json:"error,omitempty"`
	Strategy      string          `json:"strategy,omitempty"`
	StartedAt     time.Time       `json:"started_at"`
	FinishedAt    time.Time       `json:"finished_at"`
	DurationMS    int64           `json:"duration_ms"`
	Before        objectStatsFile `json:"before"`
	After         objectStatsFile `json:"after"`
	Fsck          *fsckRecordFile `json:"fsck,omitempty"`
	LastSuccessAt *time.Time      `json:"last_success_at,omitempty"`
}

// ReadRecord loads the last maintenance record of the repository of m; ok
// is false when maintenance never ran. See readRecord.
//
// Errors: requireGitDir's; readRecord's.
//
// Time: O(s) | Space: O(s), with s as in readRecord.
func (m *Maintainer) ReadRecord(_ context.Context) (domain.MaintenanceRecord, bool, error) {
	gitDir, err := requireGitDir(m.repoPath)
	if err != nil {
		return domain.MaintenanceRecord{}, false, err
	}
	return readRecord(gitDir)
}

// readRecord loads the maintenance record of the git directory gitDir; ok is
// false when there is none.
//
// Guarantees: keys missing from the file read as empty and unknown keys are
// ignored, so records of older and newer releases read; FsckRan reports that
// the file has an fsck member.
// Errors: "read maintenance record: <cause>"; "parse maintenance record:
// <cause>" for a file that is not such a JSON object, an empty one included.
// Each comes with a zero record and ok false.
// Concurrency: no lock: writeFileAtomic replaces the file by renaming, so a
// reader sees the old record or the new one, never a mix.
//
// Time: O(s) | Space: O(s), where s is the size of the file.
func readRecord(gitDir string) (domain.MaintenanceRecord, bool, error) {
	data, err := os.ReadFile(filepath.Join(gitDir, domain.MaintenanceRecordFile))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return domain.MaintenanceRecord{}, false, nil
		}
		return domain.MaintenanceRecord{}, false, fmt.Errorf("read maintenance record: %w", err)
	}
	var raw maintenanceRecordJSON
	if err := json.Unmarshal(data, &raw); err != nil {
		return domain.MaintenanceRecord{}, false, fmt.Errorf("parse maintenance record: %w", err)
	}
	record := domain.MaintenanceRecord{
		Version:    raw.Version,
		Status:     raw.Status,
		Error:      raw.Error,
		Strategy:   raw.Strategy,
		StartedAt:  raw.StartedAt,
		FinishedAt: raw.FinishedAt,
		Before:     domain.ObjectStats(raw.Before),
		After:      domain.ObjectStats(raw.After),
	}
	if raw.Fsck != nil {
		record.FsckRan = true
		record.FsckOK = raw.Fsck.OK
	}
	if raw.LastSuccessAt != nil {
		record.LastSuccessAt = *raw.LastSuccessAt
	}
	return record, true, nil
}

// WriteRecord replaces the maintenance record of the repository of m with
// record, atomically.
//
// Guarantees: JSON indented by two spaces with a final newline; times in
// UTC; duration_ms is FinishedAt minus StartedAt in whole milliseconds; fsck
// and last_success_at left out when unset; replaced as writeFileAtomic says.
// Errors: requireGitDir's; "encode maintenance record: <cause>", which no
// record causes; writeFileAtomic's.
// Concurrency: two writers race and the last rename wins, whole.
//
// Time: O(1) | Space: O(1): the record has a bounded size.
func (m *Maintainer) WriteRecord(_ context.Context, record domain.MaintenanceRecord) error {
	gitDir, err := requireGitDir(m.repoPath)
	if err != nil {
		return err
	}
	raw := maintenanceRecordJSON{
		Version:    record.Version,
		Status:     record.Status,
		Error:      record.Error,
		Strategy:   record.Strategy,
		StartedAt:  record.StartedAt.UTC(),
		FinishedAt: record.FinishedAt.UTC(),
		DurationMS: record.FinishedAt.Sub(record.StartedAt).Milliseconds(),
		Before:     objectStatsFile(record.Before),
		After:      objectStatsFile(record.After),
	}
	if record.FsckRan {
		raw.Fsck = &fsckRecordFile{OK: record.FsckOK}
	}
	if !record.LastSuccessAt.IsZero() {
		last := record.LastSuccessAt.UTC()
		raw.LastSuccessAt = &last
	}
	data, err := json.MarshalIndent(raw, "", "  ")
	if err != nil {
		return fmt.Errorf("encode maintenance record: %w", err)
	}
	return writeFileAtomic(filepath.Join(gitDir, domain.MaintenanceRecordFile), append(data, '\n'))
}

// writeFileAtomic writes data to a temp file next to path, fsyncs it and
// renames it over path, so readers never observe a torn file.
//
// Guarantees: path holds data, with mode 0600 (os.CreateTemp's, whatever the
// old file had), or keeps its old content; the temp file
// (".<name>.<random>.tmp") never stays behind on failure; the rename is
// flushed to disk on a best-effort basis (syncDirFull, its error dropped:
// the rename already happened, and a failed flush cannot undo it).
// Errors: "create temp file: <cause>"; "write <name>: ", "sync <name>: ",
// "close <name>: " and "replace <name>: ", each with its cause, where name
// is the base name of path.
//
// Time: O(s) | Space: O(1), where s is len(data).
func writeFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".*.tmp")
	if err != nil {
		return fmt.Errorf("create temp file: %w", err)
	}
	tmpName := tmp.Name()
	committed := false
	defer func() {
		if !committed {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		return fmt.Errorf("write %s: %w", filepath.Base(path), err)
	}
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("sync %s: %w", filepath.Base(path), err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close %s: %w", filepath.Base(path), err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return fmt.Errorf("replace %s: %w", filepath.Base(path), err)
	}
	committed = true
	_ = syncDirFull(dir)
	return nil
}

// requireGitDir finds the git directory of repoPath (repoPath itself, or
// its .git) and checks that it is a repository. Maintenance must never fall
// back to git's discovery, which would silently operate on an enclosing
// repository.
//
// Guarantees: the result holds a HEAD file and an objects directory; it is
// resolveGitDir's, spelled as repoPath is.
// Errors: "repository path is required" for a blank path (white space only,
// as strings.TrimSpace defines it); "<repoPath> is not a git repository"
// otherwise. Neither wraps a sentinel: unlike the handle cache's error, the
// last one matches nothing (TestCharacterizationMissingRepositoryErrors).
//
// Time: O(l) | Space: O(l), where l is len(repoPath): three stats.
func requireGitDir(repoPath string) (string, error) {
	if strings.TrimSpace(repoPath) == "" {
		return "", errors.New("repository path is required")
	}
	gitDir := resolveGitDir(repoPath)
	headInfo, headErr := os.Stat(filepath.Join(gitDir, "HEAD"))
	objectsInfo, objectsErr := os.Stat(filepath.Join(gitDir, "objects"))
	if headErr != nil || objectsErr != nil || headInfo.IsDir() || !objectsInfo.IsDir() {
		return "", fmt.Errorf("%s is not a git repository", repoPath)
	}
	return gitDir, nil
}

// objectStats walks objects/ of the git directory gitDir like `git
// count-objects`, and also counts the bytes of the pack indexes and the
// objects maintenance would consolidate (domain.ObjectStats).
//
// Guarantees: a file removed while it is listed is passed over, so a write
// or a repack running meanwhile makes the counts approximate, not an error.
// Errors: countLooseObjects' and countPacks'. The counts gathered so far come
// with the error, and callers discard them.
// Concurrency: reads only; safe beside any other operation.
//
// Time: O(n) | Space: O(d), where n is the number of entries below objects/
// and d the number of entries of its largest directory.
func objectStats(ctx context.Context, gitDir string) (domain.ObjectStats, error) {
	var stats domain.ObjectStats
	objectsDir := filepath.Join(gitDir, "objects")
	if err := countLooseObjects(ctx, objectsDir, &stats); err != nil {
		return stats, err
	}
	largest, err := countPacks(filepath.Join(objectsDir, "pack"), &stats)
	if err != nil {
		return stats, err
	}
	// Every loose object needs packing; the largest pack is the one the
	// others get merged into.
	stats.PendingObjects += stats.LooseObjects - largest
	return stats, nil
}

// countLooseObjects adds to stats the number and the bytes of the loose
// objects below objectsDir: the files of its two-hex-digit fan-out
// directories named by the rest of an object id, 38 hex digits for SHA-1 or
// 62 for SHA-256, which leaves out git's tmp_obj_* files.
//
// Errors: ctx.Err() itself, checked before each fan-out directory; "read
// objects directory: <cause>"; "stat loose object: <cause>".
//
// Time: O(n) | Space: O(d), where n is the number of entries below
// objectsDir and d the number of entries of its largest directory.
func countLooseObjects(ctx context.Context, objectsDir string, stats *domain.ObjectStats) error {
	fanout, err := os.ReadDir(objectsDir)
	if err != nil {
		return fmt.Errorf("read objects directory: %w", err)
	}
	for _, dir := range fanout {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !dir.IsDir() || len(dir.Name()) != 2 || !isHexString(dir.Name()) {
			continue
		}
		files, err := os.ReadDir(filepath.Join(objectsDir, dir.Name()))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return fmt.Errorf("read objects directory: %w", err)
		}
		for _, file := range files {
			name := file.Name()
			if file.IsDir() || (len(name) != 38 && len(name) != 62) || !isHexString(name) {
				continue
			}
			info, err := file.Info()
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return fmt.Errorf("stat loose object: %w", err)
			}
			stats.LooseObjects++
			stats.LooseBytes += info.Size()
		}
	}
	return nil
}

// countPacks adds to stats the pack files of packDir and their bytes, the
// bytes of their indexes and the objects of every pack, which its index
// counts, and returns the object count of the largest pack. A missing
// directory holds no pack.
//
// Errors: "read pack directory: <cause>"; "stat pack file: <cause>". An
// index that cannot be read (removed or replaced while listing, or not of
// version 2) adds its bytes but no objects.
//
// Time: O(p) | Space: O(p), where p is the number of entries in packDir;
// each index costs two reads of 4 bytes.
func countPacks(packDir string, stats *domain.ObjectStats) (int64, error) {
	entries, err := os.ReadDir(packDir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return 0, fmt.Errorf("read pack directory: %w", err)
	}
	var largest int64
	for _, file := range entries {
		name, ext := file.Name(), filepath.Ext(file.Name())
		if file.IsDir() || !strings.HasPrefix(name, "pack-") || (ext != ".pack" && ext != ".idx") {
			continue
		}
		info, err := file.Info()
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return 0, fmt.Errorf("stat pack file: %w", err)
		}
		if ext == ".pack" {
			stats.Packs++
			stats.PackBytes += info.Size()
			continue
		}
		stats.IdxBytes += info.Size()
		if count, err := packIndexObjectCount(filepath.Join(packDir, name)); err == nil {
			stats.PendingObjects += count
			largest = max(largest, count)
		}
	}
	return largest, nil
}

// packIndexObjectCount reads the object count of a version 2 pack index
// without loading it: the last entry of its fan-out table, which counts the
// objects whose id starts with a byte up to 0xff, that is all of them.
//
// Errors: the operating system's, unwrapped (io.EOF for a short file);
// "<name>: unsupported pack index version" for a file that does not start
// with the version 2 magic "\377tOc".
//
// Time: O(1) | Space: O(1).
func packIndexObjectCount(path string) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer func() { _ = f.Close() }()
	var head [8]byte
	if _, err := f.ReadAt(head[:], 0); err != nil {
		return 0, err
	}
	if string(head[:4]) != "\xfftOc" {
		return 0, fmt.Errorf("%s: unsupported pack index version", filepath.Base(path))
	}
	var count [4]byte
	if _, err := f.ReadAt(count[:], 8+255*4); err != nil {
		return 0, err
	}
	return int64(binary.BigEndian.Uint32(count[:])), nil
}

// isHexString reports whether value is a non-empty run of lower-case hex
// digits, the alphabet git names objects with on disk.
//
// Time: O(n) | Space: O(1), where n is len(value).
func isHexString(value string) bool {
	for i := 0; i < len(value); i++ {
		c := value[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return value != ""
}

// gitEnvRedirects are variables that would point git at another repository,
// object store or index than the one maintenance was asked to work on.
// Read-only.
var gitEnvRedirects = []string{
	"GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_OBJECT_DIRECTORY",
	"GIT_ALTERNATE_OBJECT_DIRECTORIES", "GIT_COMMON_DIR", "GIT_NAMESPACE",
}

// maintenanceGitEnv returns the environment of this process for the git that
// maintenance runs: without the gitEnvRedirects (matched in any case, as
// Windows names variables) and with GIT_TERMINAL_PROMPT=0 in place of the
// value it had, so git works on the repository it was given and never waits
// for a terminal.
//
// Time: O(v·r) | Space: O(v), where v is the number of variables and r is
// len(gitEnvRedirects).
func maintenanceGitEnv() []string {
	env := os.Environ()
	kept := make([]string, 0, len(env)+1)
	for _, kv := range env {
		name, _, _ := strings.Cut(kv, "=")
		redirects := slices.ContainsFunc(gitEnvRedirects, func(v string) bool { return strings.EqualFold(name, v) })
		if !redirects && name != "GIT_TERMINAL_PROMPT" {
			kept = append(kept, kv)
		}
	}
	return append(kept, "GIT_TERMINAL_PROMPT=0")
}

// runRepoGit runs git against exactly one repository with its output
// captured. Maintenance must never write to this process's stdout (the serve
// protocol stream) nor wait for a terminal prompt, so stdin is empty and both
// streams are buffered. The combined output is returned for diagnostics.
//
// Requires: args[0] is the git command; errors name it. repoPath is
// absolute, as the composition root binds a Maintainer: git reads
// --git-dir after -C, so a relative path would name the git directory twice
// over.
// Guarantees: git runs with -C <repoPath> --git-dir=<git dir> and
// maintenanceGitEnv, so neither discovery nor the environment can point it
// at another repository; the output, also returned with an error, is stdout
// and stderr, each trimmed, joined by a newline and trimmed again.
// Errors: requireGitDir's; "git <cmd>: <ctx.Err()>" when ctx ended, which
// killed git; otherwise gitFailure's "git <cmd>: <cause>: <stderr>", with
// stderr cut at maxFsckOutput.
// Concurrency: no shared state; git has exited when it returns.
//
// Time: O(g) | Space: O(e), where g is the work of the git command and e the
// size of its output.
func runRepoGit(ctx context.Context, repoPath string, args ...string) (string, error) {
	gitDir, err := requireGitDir(repoPath)
	if err != nil {
		return "", err
	}
	full := append([]string{"-C", repoPath, "--git-dir=" + gitDir}, args...)
	cmd := exec.CommandContext(ctx, "git", full...)
	cmd.Env = maintenanceGitEnv()
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	runErr := cmd.Run()
	output := strings.TrimSpace(strings.TrimSpace(stdout.String()) + "\n" + strings.TrimSpace(stderr.String()))
	if runErr == nil {
		return output, nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return output, fmt.Errorf("git %s: %w", args[0], ctxErr)
	}
	return output, gitFailure("git "+args[0], runErr, truncateOutput(stderr.String(), maxFsckOutput))
}

// gitFailure is the error of a git command that failed with err: label, err
// wrapped, and what git wrote on stderr when it wrote anything, so that the
// user reads git's own diagnosis.
//
// Time: O(e) | Space: O(e), where e is len(stderr).
func gitFailure(label string, err error, stderr string) error {
	if msg := strings.TrimSpace(stderr); msg != "" {
		return fmt.Errorf("%s: %w: %s", label, err, msg)
	}
	return fmt.Errorf("%s: %w", label, err)
}

// truncateOutput trims value and cuts what is left after limit bytes,
// marking the cut with "...(truncated)". The cut may split a multi-byte
// character.
//
// Time: O(n) | Space: O(limit), where n is len(value).
func truncateOutput(value string, limit int) string {
	value = strings.TrimSpace(value)
	if len(value) <= limit {
		return value
	}
	return value[:limit] + "...(truncated)"
}

// gitVersion is the version of the installed git: the numbers the repack
// strategies depend on, and the version as `git version` wrote it.
type gitVersion struct {
	major, minor int
	// raw is the version field of `git version`, e.g. "2.39.2.windows.1".
	raw string
}

// atLeast reports whether v is major.minor or a later release.
func (v gitVersion) atLeast(major, minor int) bool {
	if v.major != major {
		return v.major > major
	}
	return v.minor >= minor
}

// String returns the version as git wrote it.
func (v gitVersion) String() string {
	return v.raw
}

// detectGitVersion runs `git version` once per runtime: the first answer
// that parses is cached in rt; a failure is not, so a cancelled run or a git
// installed later does not stick.
//
// Errors: "maintenance requires the git CLI: <cause>", wrapping
// exec.ErrNotFound, when git is not on PATH; "git version: <cause>:
// <stderr>"; parseGitVersion's.
// Concurrency: holds rt.versionCache's lock while git runs, so concurrent
// first calls run git once and wait for its answer.
//
// Time: O(1) | Space: O(1), plus one run of git when nothing is cached.
func (rt *Runtime) detectGitVersion(ctx context.Context) (gitVersion, error) {
	rt.versionCache.Lock()
	defer rt.versionCache.Unlock()
	if rt.versionCache.version != nil {
		return *rt.versionCache.version, nil
	}
	cmd := exec.CommandContext(ctx, "git", "version")
	cmd.Env = maintenanceGitEnv()
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		if errors.Is(err, exec.ErrNotFound) {
			return gitVersion{}, fmt.Errorf("maintenance requires the git CLI: %w", err)
		}
		return gitVersion{}, fmt.Errorf("git version: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	version, err := parseGitVersion(stdout.String())
	if err != nil {
		return gitVersion{}, err
	}
	rt.versionCache.version = &version
	return version, nil
}

// parseGitVersion parses "git version 2.39.2.windows.1" style output: the
// third field is the version, whose first two dot-separated parts start with
// the major and the minor number.
//
// Guarantees: raw is the third field whole; a minor part that does not start
// with a digit reads as 0 ("2.x" is 2.0).
// Errors: "unrecognized git version output <output, quoted>" when the output
// is not "git version <v> ..."; "unrecognized git version <v, quoted>" when
// v does not start with a number.
//
// Time: O(n) | Space: O(n), where n is len(output).
func parseGitVersion(output string) (gitVersion, error) {
	fields := strings.Fields(output)
	if len(fields) < 3 || fields[0] != "git" || fields[1] != "version" {
		return gitVersion{}, fmt.Errorf("unrecognized git version output %q", strings.TrimSpace(output))
	}
	var numbers [2]int // major, minor
	for i, part := range strings.SplitN(fields[2], ".", len(numbers)) {
		end := 0
		for end < len(part) && part[end] >= '0' && part[end] <= '9' {
			end++
		}
		n, err := strconv.Atoi(part[:end])
		if err != nil {
			if i == 0 {
				return gitVersion{}, fmt.Errorf("unrecognized git version %q", fields[2])
			}
			break
		}
		numbers[i] = n
	}
	return gitVersion{major: numbers[0], minor: numbers[1], raw: fields[2]}, nil
}

// repackPlan picks the repack invocation for the installed git: the strategy
// to report, and the arguments of git that carry it out.
//
// Guarantees: every plan deletes the packs it makes redundant (-d), packs
// only local objects (-l) and keeps quiet (-q); unreachableExpire bounds what
// a full repack keeps of the unreachable objects.
//
// Time: O(1) | Space: O(1).
func repackPlan(version gitVersion, full bool, unreachableExpire string) (string, []string) {
	switch {
	case full && version.atLeast(2, 37):
		// Cruft packs keep recently unreachable objects (with their mtimes)
		// for the grace period instead of exploding them into loose files.
		return RepackFullCruft, []string{"repack", "-d", "-l", "-q", "--cruft", "--cruft-expiration=" + unreachableExpire}
	case full:
		// -A (not -a) loosens recently unreachable objects instead of dropping
		// them, so the prune grace period still applies (like git gc).
		return RepackFull, []string{"repack", "-A", "-d", "-l", "-q", "--unpack-unreachable=" + unreachableExpire}
	case version.atLeast(2, 33):
		return RepackGeometric, []string{"repack", "-d", "-l", "-q", "--geometric=2"}
	default:
		return RepackIncremental, []string{"repack", "-d", "-l", "-q"}
	}
}

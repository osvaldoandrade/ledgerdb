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
	"strconv"
	"strings"
	"sync"
	"time"

	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Repack strategies reported by Maintainer.Repack.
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

// maxFsckOutput caps the fsck output carried in reports.
const maxFsckOutput = 8 << 10

// Maintainer implements the git plumbing of `ledgerdb maintenance run`. It
// shells out to the git CLI because go-git cannot repack or prune.
type Maintainer struct {
	// rt holds the handles LockExclusive takes, the git version Repack
	// reads and the hooks the deletions honor.
	rt *Runtime
}

// NewMaintainer returns the git maintenance adapter of rt.
func (rt *Runtime) NewMaintainer() *Maintainer {
	return &Maintainer{rt: rt}
}

type maintenanceLock struct {
	once    sync.Once
	lock    *RepoLock
	release func()
}

func (l *maintenanceLock) Unlock() error {
	var err error
	l.once.Do(func() {
		l.release()
		err = l.lock.Unlock()
	})
	return err
}

// LockExclusive takes the cross-process repository lock exclusively and then
// the go-git handle of the runtime. The handle keeps readers in this process
// (Go SDK goroutines) from reading a pack that repack is about to delete; the
// order (file lock first, handle second) matches writers, so the two locks
// cannot deadlock.
func (m *Maintainer) LockExclusive(ctx context.Context, repoPath string, timeout time.Duration) (maintenanceapp.Unlocker, error) {
	if _, err := requireGitDir(repoPath); err != nil {
		return nil, err
	}
	lock, err := LockRepoExclusive(ctx, repoPath, timeout)
	if err != nil {
		return nil, err
	}
	repo, release, err := m.rt.acquireRepo(repoPath)
	if err != nil {
		_ = lock.Unlock()
		return nil, err
	}
	// Repack and prune replace packfiles; open descriptors would keep
	// Windows from deleting them.
	closePackDescriptors(repo)
	return &maintenanceLock{lock: lock, release: release}, nil
}

// ObjectStats counts loose objects and pack files on disk without git.
func (m *Maintainer) ObjectStats(ctx context.Context, repoPath string) (maintenanceapp.ObjectStats, error) {
	gitDir, err := requireGitDir(repoPath)
	if err != nil {
		return maintenanceapp.ObjectStats{}, err
	}
	return objectStats(ctx, gitDir)
}

// PackRefs moves loose refs into packed-refs.
func (m *Maintainer) PackRefs(ctx context.Context, repoPath string) error {
	_, err := runRepoGit(ctx, repoPath, "pack-refs", "--all")
	return err
}

// ExpireReflogs drops reflog entries older than expire.
func (m *Maintainer) ExpireReflogs(ctx context.Context, repoPath, expire string) error {
	_, err := runRepoGit(ctx, repoPath, "reflog", "expire", "--expire="+expire, "--all")
	return err
}

// Repack packs loose objects; see the Repack* strategies.
func (m *Maintainer) Repack(ctx context.Context, repoPath string, full bool, unreachableExpire string) (string, error) {
	version, err := m.rt.detectGitVersion(ctx)
	if err != nil {
		return "", err
	}
	strategy, args := repackPlan(version, full, unreachableExpire)
	if _, err := runRepoGit(ctx, repoPath, args...); err != nil {
		return strategy, err
	}
	return strategy, nil
}

// RemoveOrphanPacks deletes the pack files without an index and the indexes
// without a pack file that were last modified more than minAge ago; see
// removeOrphanPacks.
func (m *Maintainer) RemoveOrphanPacks(ctx context.Context, repoPath string, minAge time.Duration) (int, error) {
	gitDir, err := requireGitDir(repoPath)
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
// it deletes after them.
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
// maintenance run finds the same leftover and tries again.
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

// PruneLoose deletes unreachable loose objects older than expire.
func (m *Maintainer) PruneLoose(ctx context.Context, repoPath, expire string) error {
	_, err := runRepoGit(ctx, repoPath, "prune", "--expire="+expire)
	return err
}

// CheckConnectivity runs `git fsck --connectivity-only`. Problems are
// reported in the result, not as an error; an error means fsck could not run.
func (m *Maintainer) CheckConnectivity(ctx context.Context, repoPath string) (maintenanceapp.FsckReport, error) {
	output, err := runRepoGit(ctx, repoPath, "fsck", "--connectivity-only", "--no-dangling", "--no-progress")
	report := maintenanceapp.FsckReport{OK: err == nil, Output: truncateOutput(output, maxFsckOutput)}
	var exitErr *exec.ExitError
	if err != nil && !errors.As(err, &exitErr) {
		return report, err
	}
	return report, nil
}

type objectStatsFile struct {
	LooseObjects int64 `json:"loose_objects"`
	LooseBytes   int64 `json:"loose_bytes"`
	Packs        int64 `json:"packs"`
	PackBytes    int64 `json:"pack_bytes"`
	IdxBytes     int64 `json:"idx_bytes"`
	// Absent from records written before pending objects were tracked.
	PendingObjects int64 `json:"pending_objects,omitempty"`
}

type fsckRecordFile struct {
	OK bool `json:"ok"`
}

// maintenanceRecordJSON is the on-disk format of MaintenanceRecordFile.
// Fields are only ever added, so other tools can read it.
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

// ReadRecord loads the last maintenance record. ok is false when maintenance
// never ran.
func (m *Maintainer) ReadRecord(_ context.Context, repoPath string) (maintenanceapp.Record, bool, error) {
	gitDir, err := requireGitDir(repoPath)
	if err != nil {
		return maintenanceapp.Record{}, false, err
	}
	data, err := os.ReadFile(filepath.Join(gitDir, domain.MaintenanceRecordFile))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return maintenanceapp.Record{}, false, nil
		}
		return maintenanceapp.Record{}, false, fmt.Errorf("read maintenance record: %w", err)
	}
	var raw maintenanceRecordJSON
	if err := json.Unmarshal(data, &raw); err != nil {
		return maintenanceapp.Record{}, false, fmt.Errorf("parse maintenance record: %w", err)
	}
	record := maintenanceapp.Record{
		Version:    raw.Version,
		Status:     raw.Status,
		Error:      raw.Error,
		Strategy:   raw.Strategy,
		StartedAt:  raw.StartedAt,
		FinishedAt: raw.FinishedAt,
		Before:     maintenanceapp.ObjectStats(raw.Before),
		After:      maintenanceapp.ObjectStats(raw.After),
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

// WriteRecord atomically replaces the maintenance record.
func (m *Maintainer) WriteRecord(_ context.Context, repoPath string, record maintenanceapp.Record) error {
	gitDir, err := requireGitDir(repoPath)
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
	syncDir(dir)
	return nil
}

// requireGitDir resolves the git directory of repoPath and checks that it is
// a repository. Maintenance must never fall back to git's discovery, which
// would silently operate on an enclosing repository.
func requireGitDir(repoPath string) (string, error) {
	if strings.TrimSpace(repoPath) == "" {
		return "", errors.New("repository path is required")
	}
	gitDir, err := resolveGitDir(repoPath)
	if err != nil {
		return "", err
	}
	headInfo, headErr := os.Stat(filepath.Join(gitDir, "HEAD"))
	objectsInfo, objectsErr := os.Stat(filepath.Join(gitDir, "objects"))
	if headErr != nil || objectsErr != nil || headInfo.IsDir() || !objectsInfo.IsDir() {
		return "", fmt.Errorf("%s is not a git repository", repoPath)
	}
	return gitDir, nil
}

// objectStats walks objects/ like `git count-objects`, plus pack index bytes.
func objectStats(ctx context.Context, gitDir string) (maintenanceapp.ObjectStats, error) {
	var stats maintenanceapp.ObjectStats
	objectsDir := filepath.Join(gitDir, "objects")
	entries, err := os.ReadDir(objectsDir)
	if err != nil {
		return stats, fmt.Errorf("read objects directory: %w", err)
	}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		if !entry.IsDir() || len(entry.Name()) != 2 || !isHexString(entry.Name()) {
			continue
		}
		files, err := os.ReadDir(filepath.Join(objectsDir, entry.Name()))
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return stats, fmt.Errorf("read objects directory: %w", err)
		}
		for _, file := range files {
			name := file.Name()
			// SHA-1 (38) or SHA-256 (62) suffixes; skips tmp_obj_* files.
			if file.IsDir() || (len(name) != 38 && len(name) != 62) || !isHexString(name) {
				continue
			}
			info, err := file.Info()
			if err != nil {
				if errors.Is(err, os.ErrNotExist) {
					continue
				}
				return stats, fmt.Errorf("stat loose object: %w", err)
			}
			stats.LooseObjects++
			stats.LooseBytes += info.Size()
		}
	}

	packs, err := os.ReadDir(filepath.Join(objectsDir, "pack"))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			stats.PendingObjects = stats.LooseObjects
			return stats, nil
		}
		return stats, fmt.Errorf("read pack directory: %w", err)
	}
	var largestPack int64
	for _, file := range packs {
		name := file.Name()
		if file.IsDir() || !strings.HasPrefix(name, "pack-") {
			continue
		}
		ext := filepath.Ext(name)
		if ext != ".pack" && ext != ".idx" {
			continue
		}
		info, err := file.Info()
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return stats, fmt.Errorf("stat pack file: %w", err)
		}
		if ext == ".pack" {
			stats.Packs++
			stats.PackBytes += info.Size()
		} else {
			stats.IdxBytes += info.Size()
			count, err := packIndexObjectCount(filepath.Join(objectsDir, "pack", name))
			if err != nil {
				continue // removed or replaced while listing
			}
			stats.PendingObjects += count
			largestPack = max(largestPack, count)
		}
	}
	stats.PendingObjects += stats.LooseObjects - largestPack
	return stats, nil
}

// packIndexObjectCount reads the object count of a version 2 pack index (the
// last fan-out entry) without loading the index.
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
var gitEnvRedirects = []string{
	"GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_OBJECT_DIRECTORY",
	"GIT_ALTERNATE_OBJECT_DIRECTORIES", "GIT_COMMON_DIR", "GIT_NAMESPACE",
}

func maintenanceGitEnv() []string {
	env := os.Environ()
	filtered := env[:0:0]
	for _, kv := range env {
		name, _, _ := strings.Cut(kv, "=")
		redirect := false
		for _, blocked := range gitEnvRedirects {
			if strings.EqualFold(name, blocked) {
				redirect = true
				break
			}
		}
		if !redirect && name != "GIT_TERMINAL_PROMPT" {
			filtered = append(filtered, kv)
		}
	}
	return append(filtered, "GIT_TERMINAL_PROMPT=0")
}

// runRepoGit runs git against exactly one repository with its output
// captured. Maintenance must never write to this process's stdout (the serve
// protocol stream) nor wait for a terminal prompt, so stdin is empty and both
// streams are buffered. The combined output is returned for diagnostics.
func runRepoGit(ctx context.Context, repoPath string, args ...string) (string, error) {
	gitDir, err := requireGitDir(repoPath)
	if err != nil {
		return "", err
	}
	absRepo, err := filepath.Abs(repoPath)
	if err != nil {
		return "", fmt.Errorf("resolve repository path: %w", err)
	}
	full := append([]string{"-C", absRepo, "--git-dir=" + gitDir}, args...)
	cmd := exec.CommandContext(ctx, "git", full...)
	cmd.Env = maintenanceGitEnv()
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	runErr := cmd.Run()
	output := strings.TrimSpace(strings.TrimSpace(stdout.String()) + "\n" + strings.TrimSpace(stderr.String()))
	if runErr != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return output, fmt.Errorf("git %s: %w", args[0], ctxErr)
		}
		if msg := strings.TrimSpace(stderr.String()); msg != "" {
			return output, fmt.Errorf("git %s: %w: %s", args[0], runErr, truncateOutput(msg, maxFsckOutput))
		}
		return output, fmt.Errorf("git %s: %w", args[0], runErr)
	}
	return output, nil
}

func truncateOutput(value string, limit int) string {
	value = strings.TrimSpace(value)
	if len(value) <= limit {
		return value
	}
	return value[:limit] + "...(truncated)"
}

// gitVersion is a parsed `git version` output.
type gitVersion struct {
	major, minor, patch int
	raw                 string
}

func (v gitVersion) atLeast(major, minor int) bool {
	if v.major != major {
		return v.major > major
	}
	return v.minor >= minor
}

func (v gitVersion) String() string {
	return v.raw
}

// detectGitVersion runs `git version` once per runtime (successful results
// are cached; failures are retried on the next call).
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

// parseGitVersion parses "git version 2.39.2.windows.1" style output.
func parseGitVersion(output string) (gitVersion, error) {
	fields := strings.Fields(output)
	if len(fields) < 3 || fields[0] != "git" || fields[1] != "version" {
		return gitVersion{}, fmt.Errorf("unrecognized git version output %q", strings.TrimSpace(output))
	}
	parts := strings.Split(fields[2], ".")
	numbers := make([]int, 3)
	for i := 0; i < len(parts) && i < 3; i++ {
		digits := parts[i]
		end := 0
		for end < len(digits) && digits[end] >= '0' && digits[end] <= '9' {
			end++
		}
		n, err := strconv.Atoi(digits[:end])
		if err != nil {
			if i == 0 {
				return gitVersion{}, fmt.Errorf("unrecognized git version %q", fields[2])
			}
			break
		}
		numbers[i] = n
	}
	return gitVersion{major: numbers[0], minor: numbers[1], patch: numbers[2], raw: fields[2]}, nil
}

// repackPlan picks the repack invocation for the installed git.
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

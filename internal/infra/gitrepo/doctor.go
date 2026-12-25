package gitrepo

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/go-git/go-git/v5/plumbing"
	formatcfg "github.com/go-git/go-git/v5/plumbing/format/config"
	doctorapp "github.com/osvaldoandrade/ledgerdb/internal/app/doctor"
)

const (
	doctorMainRef     = plumbing.ReferenceName("refs/heads/main")
	doctorTrackingRef = plumbing.ReferenceName(doctorapp.RemoteTrackingRef)
	// remoteCompareTimeout bounds the history walk of the ahead/behind
	// comparison, which is O(history) on diverged refs.
	remoteCompareTimeout = 30 * time.Second
)

// rootLockFiles are git lock files kept at the top of the git directory.
// ledgerdb.lock (RepoLockFile) is deliberately absent: it is a persistent
// flock target, not a lock that signals an in-flight write.
var rootLockFiles = []string{"packed-refs.lock", "HEAD.lock", "config.lock", "shallow.lock", "index.lock"}

// Inspector implements doctor.RepoInspector. It never writes to the
// repository (no lock file, no ref update, no object).
type Inspector struct {
	// store reads through the handles of the runtime the inspector was made
	// from.
	store *Store
}

// NewInspector returns the doctor adapter of rt.
func (rt *Runtime) NewInspector() *Inspector {
	return &Inspector{store: rt.NewStore(StoreOptions{})}
}

// Inspect collects refs, manifest, object, lock, config and maintenance facts.
func (i *Inspector) Inspect(ctx context.Context, repoPath string) (doctorapp.RepoFacts, error) {
	if err := ctx.Err(); err != nil {
		return doctorapp.RepoFacts{}, err
	}
	gitDir, err := requireGitDir(repoPath)
	if err != nil {
		return doctorapp.RepoFacts{}, err
	}
	facts := doctorapp.RepoFacts{GitDir: gitDir}
	facts.Main = i.store.rt.inspectMainRef(repoPath, gitDir)
	facts.Manifest = inspectManifest(repoPath)
	if facts.Objects, err = objectStats(ctx, gitDir); err != nil {
		return doctorapp.RepoFacts{}, err
	}
	if facts.LockFiles, err = findLockFiles(gitDir); err != nil {
		return doctorapp.RepoFacts{}, err
	}
	facts.GCAuto = readGCAuto(gitDir)
	record, ok, err := i.store.rt.NewMaintainer().ReadRecord(ctx, repoPath)
	switch {
	case err != nil:
		facts.MaintenanceError = err.Error()
	case ok:
		facts.Maintenance = &record
	}
	return facts, nil
}

// DetectFormat infers the stream format from the documents tree.
func (i *Inspector) DetectFormat(ctx context.Context, repoPath string) (doctorapp.FormatFacts, error) {
	format, err := i.store.rt.DetectStreamFormat(ctx, repoPath)
	if err != nil {
		return doctorapp.FormatFacts{}, err
	}
	return doctorapp.FormatFacts{
		Found:       format.Found,
		Layout:      string(format.Layout),
		HistoryMode: string(format.HistoryMode),
	}, nil
}

// Remote compares main with refs/remotes/origin/main. Equal refs are answered
// without walking history.
func (i *Inspector) Remote(ctx context.Context, repoPath, mainHash string) (doctorapp.RemoteFacts, error) {
	facts := doctorapp.RemoteFacts{TrackingRef: doctorapp.RemoteTrackingRef}
	gitDir, err := requireGitDir(repoPath)
	if err != nil {
		return facts, err
	}
	remote, err := readRefValue(gitDir, doctorTrackingRef)
	if err != nil {
		return facts, err
	}
	if remote.IsZero() {
		return facts, nil
	}
	facts.Present = true
	facts.Hash = remote.String()
	switch mainHash {
	case "":
		facts.LocalMissing = true
		return facts, nil
	case facts.Hash:
		return facts, nil
	}
	walkCtx, cancel := context.WithTimeout(ctx, remoteCompareTimeout)
	defer cancel()
	ahead, behind, err := i.store.AheadBehind(walkCtx, repoPath, doctorMainRef.String(), doctorapp.RemoteTrackingRef)
	if err != nil {
		return facts, err
	}
	facts.Ahead, facts.Behind = ahead, behind
	return facts, nil
}

// CommitsBehind walks first parents from head until ancestor (LedgerDB
// history is linear). An ancestor that is not in the repository is reported
// without walking, since it can never be reached.
func (i *Inspector) CommitsBehind(ctx context.Context, repoPath, ancestor, head string, limit int) (doctorapp.LagFacts, error) {
	var lag doctorapp.LagFacts
	if !plumbing.IsHash(head) {
		return lag, fmt.Errorf("invalid head commit %q", head)
	}
	if !plumbing.IsHash(ancestor) {
		return lag, nil
	}
	repo, release, err := i.store.rt.acquireRepo(repoPath)
	if err != nil {
		return lag, err
	}
	defer release()

	ancestorHash := plumbing.NewHash(ancestor)
	if _, err := repo.CommitObject(ancestorHash); err != nil {
		if errors.Is(err, plumbing.ErrObjectNotFound) {
			return lag, nil
		}
		return lag, fmt.Errorf("read sidecar commit: %w", err)
	}
	lag.AncestorKnown = true

	current, err := repo.CommitObject(plumbing.NewHash(head))
	if err != nil {
		return lag, fmt.Errorf("read head commit: %w", err)
	}
	for {
		if err := ctx.Err(); err != nil {
			return lag, err
		}
		if current.Hash == ancestorHash {
			lag.Found = true
			return lag, nil
		}
		if lag.Commits >= limit {
			lag.Truncated = true
			return lag, nil
		}
		if current.NumParents() == 0 {
			return lag, nil
		}
		parent, err := current.Parent(0)
		if err != nil {
			return lag, fmt.Errorf("read parent of %s: %w", current.Hash, err)
		}
		current = parent
		lag.Commits++
	}
}

// ReadMainHead returns the commit refs/heads/main points to ("" when the
// repository has no commits). It reads the ref files directly, without the
// cached go-git handle, so it is cheap enough to call around every request.
func ReadMainHead(repoPath string) (string, error) {
	gitDir, err := requireGitDir(repoPath)
	if err != nil {
		return "", err
	}
	hash, err := readRefValue(gitDir, doctorMainRef)
	if err != nil {
		return "", err
	}
	if hash.IsZero() {
		return "", nil
	}
	return hash.String(), nil
}

// inspectMainRef reports refs/heads/main and whether the commit it points to
// reads through the handle of rt.
func (rt *Runtime) inspectMainRef(repoPath, gitDir string) doctorapp.MainFacts {
	// readRefValue treats an empty loose ref as absent, but for git an empty
	// refs/heads/main is a broken ref: the symptom of a torn ref write.
	loosePath := filepath.Join(gitDir, filepath.FromSlash(doctorMainRef.String()))
	if data, err := os.ReadFile(loosePath); err == nil && strings.TrimSpace(string(data)) == "" {
		return doctorapp.MainFacts{Error: "the loose ref file is empty (torn ref write?)"}
	}
	hash, err := readRefValue(gitDir, doctorMainRef)
	if err != nil {
		return doctorapp.MainFacts{Error: err.Error()}
	}
	if hash.IsZero() {
		return doctorapp.MainFacts{}
	}
	facts := doctorapp.MainFacts{Exists: true, Hash: hash.String()}
	repo, release, err := rt.acquireRepo(repoPath)
	if err != nil {
		facts.Error = err.Error()
		return facts
	}
	defer release()
	if _, err := repo.CommitObject(hash); err != nil {
		facts.Error = fmt.Sprintf("points to commit %s that cannot be read: %v", hash, err)
	}
	return facts
}

func inspectManifest(repoPath string) doctorapp.ManifestFacts {
	data, err := os.ReadFile(filepath.Join(repoPath, "db.yaml"))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return doctorapp.ManifestFacts{}
		}
		return doctorapp.ManifestFacts{Present: true, Error: err.Error()}
	}
	manifest, err := parseManifest(data)
	if err != nil {
		return doctorapp.ManifestFacts{Present: true, Error: err.Error()}
	}
	return doctorapp.ManifestFacts{
		Present:     true,
		Layout:      string(manifest.StreamLayout),
		HistoryMode: string(manifest.HistoryMode),
	}
}

func findLockFiles(gitDir string) ([]doctorapp.LockFile, error) {
	locks := make([]doctorapp.LockFile, 0)
	for _, name := range rootLockFiles {
		info, err := os.Stat(filepath.Join(gitDir, name))
		if err == nil && !info.IsDir() {
			locks = append(locks, doctorapp.LockFile{Path: name, ModTime: info.ModTime()})
		}
	}
	refsDir := filepath.Join(gitDir, "refs")
	err := filepath.WalkDir(refsDir, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if errors.Is(walkErr, fs.ErrNotExist) {
				return nil
			}
			return walkErr
		}
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".lock") {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		rel, err := filepath.Rel(gitDir, path)
		if err != nil {
			return err
		}
		locks = append(locks, doctorapp.LockFile{Path: filepath.ToSlash(rel), ModTime: info.ModTime()})
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("scan ref locks: %w", err)
	}
	return locks, nil
}

// readGCAuto reads gc.auto from the repository config file with the plain
// ini decoder (go-git's full config parser rejects configs it cannot model).
func readGCAuto(gitDir string) doctorapp.GCAutoFacts {
	data, err := os.ReadFile(filepath.Join(gitDir, "config"))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return doctorapp.GCAutoFacts{}
		}
		return doctorapp.GCAutoFacts{Error: err.Error()}
	}
	raw := formatcfg.New()
	if err := formatcfg.NewDecoder(bytes.NewReader(data)).Decode(raw); err != nil {
		return doctorapp.GCAutoFacts{Error: err.Error()}
	}
	if !raw.HasSection("gc") {
		return doctorapp.GCAutoFacts{}
	}
	section := raw.Section("gc")
	if !section.HasOption("auto") {
		return doctorapp.GCAutoFacts{}
	}
	return doctorapp.GCAutoFacts{Set: true, Value: strings.TrimSpace(section.Options.Get("auto"))}
}

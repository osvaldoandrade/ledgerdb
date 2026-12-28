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
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// The refs the doctor reads, and the bound of its history walk.
const (
	// doctorMainRef is refs/heads/main, the ledger, typed for the ref
	// readers.
	doctorMainRef = plumbing.ReferenceName(mainRefName)
	// doctorTrackingRef is the remote-tracking branch main is compared with.
	doctorTrackingRef = plumbing.ReferenceName(doctorapp.RemoteTrackingRef)
	// remoteCompareTimeout bounds the history walk of the ahead/behind
	// comparison, which is O(history) on diverged refs.
	remoteCompareTimeout = 30 * time.Second
)

// rootLockFiles are git lock files kept at the top of the git directory.
// ledgerdb.lock (RepoLockFile) is deliberately absent: it is a persistent
// flock target, not a lock that signals an in-flight write. Read-only.
var rootLockFiles = []string{"packed-refs.lock", "HEAD.lock", "config.lock", "shallow.lock", "index.lock"}

// Inspector implements doctor.RepoInspector for one repository. It never
// writes to the repository (no lock file, no ref update, no object).
//
// Concurrency: an Inspector never changes after NewInspector and its methods
// may be called from any goroutine. They take no repository lock, so a write
// in flight shows in the facts as it stands on disk; the reads of objects go
// through the runtime's handle, which they hold while they read.
type Inspector struct {
	// store is bound to the repository inspected and reads through the
	// handles of the runtime the inspector was made from.
	store *Store
}

// NewInspector returns the doctor adapter of rt for the repository at
// repoPath, used as given (see Store).
//
// Time: O(1) | Space: O(1).
func (rt *Runtime) NewInspector(repoPath string) *Inspector {
	return &Inspector{store: rt.NewStore(repoPath, StoreOptions{})}
}

// Inspect collects the cheap local facts of the repository of i:
// refs/heads/main, db.yaml, the object counts, the lock files, gc.auto and
// the last maintenance record, without walking history.
//
// Guarantees: every problem but a git directory that cannot be read is a
// fact, not an error: a broken main ref, an invalid db.yaml, an unreadable
// config or maintenance record.
// Errors: ctx.Err() itself; requireGitDir's; objectStats' and
// findLockFiles'.
// Concurrency: see Inspector.
//
// Time: O(n + f) | Space: O(d + f), where n is the number of entries below
// objects/, d the number of entries of its largest directory and f the
// number of entries below refs/.
func (i *Inspector) Inspect(ctx context.Context) (doctorapp.RepoFacts, error) {
	if err := ctx.Err(); err != nil {
		return doctorapp.RepoFacts{}, err
	}
	repoPath := i.store.repoPath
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
	record, ok, err := readRecord(gitDir)
	switch {
	case err != nil:
		facts.MaintenanceError = err.Error()
	case ok:
		facts.Maintenance = &record
	}
	return facts, nil
}

// DetectFormat infers the stream format of the repository of i from its
// documents tree, as Runtime.DetectStreamFormat does, in the doctor's terms.
//
// Errors: DetectStreamFormat's, the ambiguity of the format among them; the
// doctor service reports them in its check.
//
// Time: O(c·w) | Space: O(w), with c and w as in DetectStreamFormat.
func (i *Inspector) DetectFormat(ctx context.Context) (doctorapp.FormatFacts, error) {
	format, err := i.store.rt.DetectStreamFormat(ctx, i.store.repoPath)
	if err != nil {
		return doctorapp.FormatFacts{}, err
	}
	return doctorapp.FormatFacts{
		Found:       format.Found,
		Layout:      string(format.Layout),
		HistoryMode: string(format.HistoryMode),
	}, nil
}

// Remote compares main of the repository of i, at mainHash ("" when it does
// not exist), with refs/remotes/origin/main. Equal refs are answered without
// walking history.
//
// Guarantees: TrackingRef is always set; Present is false, without error,
// when the tracking ref does not exist, and LocalMissing is set when main
// does not.
// Errors: requireGitDir's; readRefValue's, for the tracking ref;
// AheadBehind's, among them one that wraps context.DeadlineExceeded when the
// walk outlasts remoteCompareTimeout. Each comes with the facts gathered so
// far.
// Concurrency: the walk holds the handle of the repository.
//
// Time: O(h) | Space: O(h), where h is the number of commits reachable from
// either ref; O(1) when the two are equal.
func (i *Inspector) Remote(ctx context.Context, mainHash string) (doctorapp.RemoteFacts, error) {
	facts := doctorapp.RemoteFacts{TrackingRef: doctorapp.RemoteTrackingRef}
	gitDir, err := requireGitDir(i.store.repoPath)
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
	ahead, behind, err := i.store.AheadBehind(walkCtx, doctorMainRef.String(), doctorapp.RemoteTrackingRef)
	if err != nil {
		return facts, err
	}
	facts.Ahead, facts.Behind = ahead, behind
	return facts, nil
}

// CommitsBehind walks first parents from head until ancestor (LedgerDB
// history is linear) in the repository of i, counting the commits on the
// way, up to limit. An
// ancestor that is not in the repository is reported without walking, since
// it can never be reached.
//
// Guarantees: an ancestor that is not a full hash is unknown, with zero
// facts and no error; Found reports that the walk reached ancestor and
// Truncated that limit stopped it first; a walk that ends at a root commit
// sets neither.
// Errors: "invalid head commit <head, quoted>" for a head that is not a
// full hash; the handle cache's; "read sidecar commit: <cause>", but for an
// ancestor that is not in the repository; "read head commit: <cause>";
// "read parent of <hash>: <cause>"; ctx.Err() itself, checked before each
// step. Each comes with the facts gathered so far.
// Concurrency: holds the handle of the repository for the whole walk.
//
// Time: O(min(k, limit)) | Space: O(1), where k is the distance from head to
// ancestor along first parents.
func (i *Inspector) CommitsBehind(ctx context.Context, ancestor, head string, limit int) (doctorapp.LagFacts, error) {
	var lag doctorapp.LagFacts
	if !plumbing.IsHash(head) {
		return lag, fmt.Errorf("invalid head commit %q", head)
	}
	if !plumbing.IsHash(ancestor) {
		return lag, nil
	}
	repo, release, err := i.store.rt.acquireRepo(i.store.repoPath)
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
// cached go-git handle, so it is cheap enough to call around every request
// (serve does).
//
// Guarantees: an empty loose ref reads as absent (see readRefValue): a torn
// main reads as "" here, and Inspect is what reports it.
// Errors: requireGitDir's; readRefValue's, "ref refs/heads/main holds an
// invalid value" among them.
// Concurrency: no lock and no handle, so it never waits for an operation; a
// ref being moved reads as its old or its new value.
//
// Time: O(1) | Space: O(1), plus a scan of packed-refs when main is not a
// loose ref.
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
//
// Guarantees: never fails: an empty loose ref, an unreadable or invalid ref,
// a handle that cannot be opened and a commit that cannot be read are each
// reported in Error; a missing ref is the zero facts.
// Concurrency: holds the handle of repoPath while it reads the commit.
//
// Time: O(1) | Space: O(1), plus a scan of packed-refs when main is not a
// loose ref.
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

// inspectManifest reports db.yaml in the doctor's terms: absent, present
// with the first problem that keeps it from being used, or present with its
// layout and history mode.
//
// Guarantees: never fails; a file that cannot be read is Present, with the
// operating system's error text.
//
// Time: O(m) | Space: O(m), where m is the size of db.yaml.
func inspectManifest(repoPath string) doctorapp.ManifestFacts {
	data, err := os.ReadFile(filepath.Join(repoPath, domain.ManifestFileName))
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

// findLockFiles lists the git lock files of gitDir, fresh or stale, with
// their modification times: the rootLockFiles at its top and every *.lock
// below refs/. The doctor service decides which ones are stale.
//
// Guarantees: a non-nil list, the root files first in rootLockFiles order,
// then those of refs/ in lexical order; each path is relative to gitDir,
// with forward slashes. A missing refs/, and a lock removed while it is
// listed, are passed over.
// Errors: "scan ref locks: <cause>".
//
// Time: O(f) | Space: O(f), where f is the number of entries below refs/.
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
//
// Guarantees: never fails; Set is false when the file, the section or the
// option is missing, and Error holds the text of a file that cannot be read
// or decoded. The value is trimmed, not interpreted.
//
// Time: O(s) | Space: O(s), where s is the size of the config file.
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

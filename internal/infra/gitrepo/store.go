package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// Store is the git adapter of the use cases for one repository: it reads
// and writes the repository at repoPath, with its options, through the
// handles of its runtime.
//
// Invariants: rt is never nil, and repoPath, options and durabilityErr
// never change once NewStore returned. repoPath is used as given: the
// composition root binds the path its driver resolved once (absolute and
// clean), so the handle cache, the locks and the git commands key on it as
// it is and resolve nothing (see repoCacheKey). options.Durability is a
// level domain.ParseDurability read, unless durabilityErr is set.
// Concurrency: safe for concurrent use. A store keeps no mutable state of
// its own: every operation goes through the handle of repoPath in rt, which
// puts the operations of one process on one repository in line (see
// repoHandle).
// Why a store per repository and state per runtime: a composition root
// builds the stores of the repository a command or a client works on, with
// the options (durability, signing) it chose for it, while
// the handles must be shared by every store of the process. The operations
// whose repository is an argument (Clone, RestoreBundle, ForgetRepo) are
// the runtime's.
type Store struct {
	rt       *Runtime
	repoPath string
	options  StoreOptions
	// durabilityErr is the error of domain.ParseDurability for the
	// durability the root chose, when it is not one: every write of the
	// store returns it.
	durabilityErr error
}

// StoreOptions are what a composition root chooses for the writes of a
// store; reads ignore them.
//
// Why no history mode: a write carries the mode of the use case that built
// it (chain.TxWrite.HistoryMode), and the commits of a sync follow the mode
// of the service that runs it (remote.NewService), so a root cannot
// configure the store and the use cases differently.
type StoreOptions struct {
	// SignCommits makes every write create its commit with
	// `git commit-tree -S`, signed with SignKey, or with the key git
	// configures when SignKey is empty.
	SignCommits bool
	SignKey     string
	// Durability is DurabilityFull (default when empty), DurabilityOrdered or
	// DurabilityRelaxed.
	// Invalid values make writes fail with ErrInvalidDurability.
	Durability domain.Durability
}

// NewStore returns a store bound to the repository at repoPath, with
// options, that works through the handles of rt, so that it shares them
// with every other store, maintainer and inspector of rt (see Runtime).
// There is no store without a runtime: one made on its own would silently
// get a cache of its own.
//
// Requires: repoPath is the path the driver resolved (absolute and clean)
// or, to let an operation refuse it, the blank path the user gave; nothing
// here resolves or checks it.
// Guarantees: the durability is read once, here (domain.ParseDurability),
// and the store keeps the level it names, DurabilityFull for the empty one.
// A durability that does not exist is not refused here: the store keeps
// the value as given, and its writes fail with the parser's error.
// Concurrency: safe from any goroutine; it reads nothing of rt.
func (rt *Runtime) NewStore(repoPath string, options StoreOptions) *Store {
	s := &Store{rt: rt, repoPath: repoPath, options: options}
	if durability, err := domain.ParseDurability(string(options.Durability)); err != nil {
		s.durabilityErr = err
	} else {
		s.options.Durability = durability
	}
	return s
}

// Init creates a bare repository at the path of s; see initRepo.
//
// Errors and concurrency: those of initRepo; before them, and before
// anything is created, the error of domain.ParseDurability for a store
// whose durability does not exist. `ledgerdb init` writes db.yaml next,
// which is flushed as that durability says (WriteManifest): a level nobody
// can read is refused here, not after the repository exists without its
// manifest.
//
// Time: O(1) | Space: O(1): a fixed set of directories and files.
func (s *Store) Init(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.durabilityErr != nil {
		return s.durabilityErr
	}
	return initRepo(ctx, s.repoPath)
}

// initRepo creates a bare repository at repoPath, and the missing
// directories above it, with HEAD naming refs/heads/main and the git
// configuration LedgerDB relies on (applyRepoDefaults). It writes no
// manifest and no commit: main appears with the first write. Store.Init and
// Runtime.RestoreBundle share it, so that a restored repository is
// configured as one `ledgerdb init` created.
//
// Guarantees: a call that fails leaves no repository it half configured:
// the HEAD it wrote is removed again, and without HEAD the directory holds
// no repository, to git as to LedgerDB. What stays (the directory, objects/
// and refs/, a config file) is what a second init completes, once what
// failed the first is out of the way. A HEAD that was there before the call
// is never removed, whatever fails: it is another repository's.
// Errors: ctx.Err() before anything is created;
// git.ErrRepositoryAlreadyExists, wrapped, which callers match, when
// repoPath already holds a repository. Other errors name the failed step
// and wrap its cause.
// Concurrency: takes no lock, since no other operation can use a repository
// that does not exist yet; two inits of one path race in go-git, and one of
// them reports the repository as existing.
// Why the look at HEAD before anything is created: it is what tells a HEAD
// of this call from one that was there, when go-git fails after it wrote
// one; a failure cannot tell, since go-git also fails before it looks.
//
// Time: O(1) | Space: O(1): a fixed set of directories and files.
func initRepo(ctx context.Context, repoPath string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	if err := os.MkdirAll(repoPath, 0o755); err != nil {
		return fmt.Errorf("create repo dir: %w", err)
	}

	head := filepath.Join(repoPath, "HEAD")
	_, statErr := os.Lstat(head)
	err := createRepo(repoPath)
	// A HEAD that was not there is this call's; one that go-git reports as
	// a repository (two inits at once) is the other call's.
	if err != nil && errors.Is(statErr, fs.ErrNotExist) && !errors.Is(err, git.ErrRepositoryAlreadyExists) {
		_ = platform.RemoveShared(head)
	}
	return err
}

// createRepo is the two steps of initRepo that write the repository: go-git
// creates it, bare, with HEAD at refs/heads/main, and applyRepoDefaults
// completes its configuration.
//
// Errors: see initRepo, which takes back what a failure here leaves.
// Why HEAD is named to go-git, and not set after it: go-git points the HEAD
// of a new repository at refs/heads/master, which LedgerDB never writes;
// asked for main, it writes HEAD once, and no failure can leave it at a
// branch that will never exist. `git clone`, `status` and the tools that
// resolve HEAD then see the ledger.
//
// Time: O(1) | Space: O(1): a fixed set of directories and files.
func createRepo(repoPath string) error {
	repo, err := git.PlainInitWithOptions(repoPath, &git.PlainInitOptions{
		Bare:        true,
		InitOptions: git.InitOptions{DefaultBranch: plumbing.ReferenceName(mainRefName)},
	})
	if err != nil {
		if errors.Is(err, git.ErrRepositoryAlreadyExists) {
			return fmt.Errorf("repository already exists: %w", err)
		}
		return fmt.Errorf("init git repo: %w", err)
	}
	return applyRepoDefaults(repo)
}

// applyRepoDefaults sets the git configuration LedgerDB relies on:
//   - gc.auto=0 and receive.autogc=false: git must never start a gc on its own
//     (after a fetch, merge or receive-pack) concurrently with writers.
//     Maintenance is explicit and runs under the exclusive repository lock.
//   - core.logAllRefUpdates=true: git records reflogs for ref moves made by
//     git itself too (bare repositories default to false), so every move of
//     main can be audited and recovered.
//
// Guarantees: the keys already set are kept; go-git rewrites the whole file.
// Errors: go-git's error reading or writing the configuration, wrapped.
// Concurrency: the caller makes sure no other process rewrites the
// configuration at the same time: initRepo and Runtime.Clone run it on a
// repository they have just created.
//
// Time: O(c) | Space: O(c), where c is the size of the configuration.
func applyRepoDefaults(repo *git.Repository) error {
	cfg, err := repo.Config()
	if err != nil {
		return fmt.Errorf("read git config: %w", err)
	}
	cfg.Raw.Section("gc").SetOption("auto", "0")
	cfg.Raw.Section("receive").SetOption("autogc", "false")
	cfg.Raw.Section("core").SetOption("logAllRefUpdates", "true")
	if err := repo.SetConfig(cfg); err != nil {
		return fmt.Errorf("write git config: %w", err)
	}
	return nil
}

// LoadManifest returns the manifest of the repository of s, without where
// it came from: db.yaml when it exists, else the format detected from the
// documents, else the defaults (see Runtime.ResolveManifest, which it calls
// with the path of s as both the resolved and the given path). With
// WriteManifest it is the manifest port of the migrations.
//
// Errors and concurrency: domain.ErrRepoPathRequired, itself, for a store
// bound to a blank path, before anything is read: the migrations keep no
// path of their own to check, and without this guard the blank path would
// name the working directory, whose db.yaml would be read. Then those of
// Runtime.ResolveManifest; ctx ends a detection between two collections.
//
// Time: O(m) | Space: O(m), where m is the size of db.yaml; without one,
// the cost of detecting the format (see Runtime.ResolveManifest).
func (s *Store) LoadManifest(ctx context.Context) (domain.Manifest, error) {
	if err := domain.RequireRepoPath(s.repoPath); err != nil {
		return domain.Manifest{}, err
	}
	manifest, _, err := s.rt.ResolveManifest(ctx, s.repoPath, s.repoPath)
	return manifest, err
}

// WriteManifest writes db.yaml, rendered from manifest, at the path of s
// (outside .git in a checkout), in place of the content that is there
// (platform.OverwriteFilesAtomic), and makes it as durable as the store's
// durability says.
//
// Guarantees: db.yaml holds the bytes renderManifest gives, or keeps its old
// content: a crash of the process during `init` or `migrate apply` cannot
// tear the manifest of the repository, and a reader in another process
// never reads half of it. Everything else is as a plain write leaves it: a
// new file gets mode 0644, a file that exists keeps its mode, and a
// symbolic link at db.yaml stays, the file it names being the one written.
// A db.yaml that already holds these bytes is not written at all,
// at any durability, and keeps its modification time, which nothing reads.
// Durability (Runtime.persistConfig; the empty level is full):
//   - full: once WriteManifest returns nil the manifest it wrote survives a
//     power loss; before that a power loss leaves the old one or the new
//     one. It costs one flush of the device. A db.yaml it found holding
//     these bytes was not written, and is as durable as the write that put
//     them there.
//   - ordered: a power loss leaves the old manifest or the new one, never
//     an empty or a torn one, and may lose the write. No device flush.
//   - relaxed: nothing is flushed; what a power loss leaves of the file is
//     the file system's to say.
//
// What it does not cover: the repository `init` created just before (HEAD,
// the git configuration, the directory itself) is written by go-git, which
// flushes nothing.
// Errors: ctx.Err() before anything is written; the error of
// domain.ParseDurability, wrapping domain.ErrInvalidDurability, for a
// durability that does not exist, with nothing written, as a document write
// answers it; the error of the file system, wrapped, which names db.yaml (a
// file the process may not write is refused with nothing written) or, when
// the directory could not be flushed under full durability, the directory:
// the file is in place then, and its durability unknown.
// Concurrency: takes no lock; writers race and the last rename wins, whole.
//
// Time: O(m) | Space: O(m), where m is the size of the manifest.
func (s *Store) WriteManifest(ctx context.Context, manifest domain.Manifest) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.durabilityErr != nil {
		return s.durabilityErr
	}
	file := platform.Overwrite{Path: filepath.Join(s.repoPath, domain.ManifestFileName), Data: []byte(renderManifest(manifest)), Perm: 0o644}
	if _, err := platform.OverwriteFilesAtomic([]platform.Overwrite{file}, s.rt.persistConfig(s.options.Durability)); err != nil {
		return fmt.Errorf("write manifest: %w", err)
	}
	return nil
}

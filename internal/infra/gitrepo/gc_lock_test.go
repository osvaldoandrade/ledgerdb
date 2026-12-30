package gitrepo

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/gitexec"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// The environment of the process TestGitKeepsTheRepositoryLockedWhenItsParentIsKilled
// starts: the step it runs, the repository and the git it runs it with.
const (
	lockHelperStep = "LEDGERDB_TEST_LOCK_HELPER"
	lockHelperRepo = "LEDGERDB_TEST_LOCK_REPO"
	lockHelperGit  = "LEDGERDB_TEST_LOCK_GIT"
)

// waitingGit is a fake git that records its arguments, then waits for the
// file release to appear: a git that is still at work. The test that makes
// it creates release at its end at the latest, so no script outlives it.
func waitingGit(t *testing.T) (bin, started, release string) {
	t.Helper()
	release = filepath.Join(t.TempDir(), "release")
	bin, started = gittest.FakeGit(t, "while [ ! -e '"+release+"' ]; do sleep 0.02; done")
	t.Cleanup(func() { _ = os.WriteFile(release, nil, 0o644) })
	return bin, started, release
}

// TestReadsGoOnBesideTheGitOfMaintenance checks that the handle of a
// repository is not kept while git gc or the git of a maintenance run work
// on it: a read of the same runtime is served while git runs, where it used
// to wait for git to end. Writers are kept out all the while, by the
// repository lock. On Windows the handle is kept, and the read waits.
func TestReadsGoOnBesideTheGitOfMaintenance(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	steps := map[string]func(*Runtime, *Store, string) error{
		"gc": func(_ *Runtime, store *Store, _ string) error { return store.RunGC(ctx, "") },
		"maintenance run": func(rt *Runtime, _ *Store, repo string) error {
			m := rt.NewMaintainer(repo)
			unlock, err := m.LockExclusive(ctx, time.Minute)
			if err != nil {
				return err
			}
			return errors.Join(m.PackRefs(ctx), unlock.Unlock())
		},
	}
	for name, step := range steps {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			bin, started, release := waitingGit(t)
			rt := newTestRuntime(t)
			store, repo := charRepoWithDocs(t, rt, "a")
			rt.git.Bin = bin
			state := domain.StatePath(domain.StreamLayoutSharded, "users", "a")

			ended := make(chan error, 1)
			go func() { ended <- step(rt, store, repo) }()
			testutil.WaitFor(t, "git to start", func() bool { _, err := os.Stat(started); return err == nil })

			if _, err := objstore.LockRepoShared(ctx, repo, 0); !errors.Is(err, domain.ErrRepoBusy) {
				t.Errorf("a writer got the repository lock while git runs: %v", err)
			}
			read := make(chan error, 1)
			go func() {
				_, err := store.LoadHeadTx(ctx, state)
				read <- err
			}()
			if handleAcrossGit {
				select {
				case err := <-read:
					t.Errorf("a read was served while git runs on Windows: %v", err)
				case <-time.After(100 * time.Millisecond):
				}
			} else if err := testutil.Receive(t, "a read beside the git of "+name, read); err != nil {
				t.Errorf("read beside git: %v", err)
			}

			if err := os.WriteFile(release, nil, 0o644); err != nil {
				t.Fatal(err)
			}
			if err := testutil.Receive(t, "the "+name+" to end", ended); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if handleAcrossGit {
				if err := testutil.Receive(t, "the read after git", read); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

// TestGitKeepsTheRepositoryLockedWhenItsParentIsKilled checks what the
// descriptor a git of maintenance inherits is for: a process that runs git
// gc, or a step of a maintenance run, is killed while git still works, and
// the repository stays locked against writers until that git is gone, where
// the lock used to end with the process and leave git deleting objects
// beside the writes. The process is this test binary, started again to run
// TestLockHelperProcess; git is a script that waits (unix only).
func TestGitKeepsTheRepositoryLockedWhenItsParentIsKilled(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, step := range []string{"gc", "run"} {
		t.Run(step, func(t *testing.T) {
			t.Parallel()
			bin, started, release := waitingGit(t)
			_, repo := charRepoWithDocs(t, newTestRuntime(t), "a")

			helper := exec.Command(os.Args[0], "-test.run=^TestLockHelperProcess$")
			helper.Env = append(os.Environ(), lockHelperStep+"="+step, lockHelperRepo+"="+repo, lockHelperGit+"="+bin)
			if err := helper.Start(); err != nil {
				t.Fatal(err)
			}
			testutil.WaitFor(t, "the git of the helper process to start", func() bool { _, err := os.Stat(started); return err == nil })
			if err := helper.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			_ = helper.Wait()

			if lock, err := objstore.LockRepoShared(ctx, repo, 0); !errors.Is(err, domain.ErrRepoBusy) {
				_ = lock.Unlock()
				t.Fatalf("a writer got the repository lock while the git of a killed %s still runs: %v", step, err)
			}
			if err := os.WriteFile(release, nil, 0o644); err != nil {
				t.Fatal(err)
			}
			testutil.WaitFor(t, "the lock to end with the git that inherited it", func() bool {
				lock, err := objstore.LockRepoShared(ctx, repo, 0)
				_ = lock.Unlock()
				return err == nil
			})
		})
	}
}

// TestLockHelperProcess is the process the test above kills: it runs git gc
// or one step of a maintenance run on the repository it is given, with the
// git it is given, and does nothing when the test binary runs as usual.
func TestLockHelperProcess(t *testing.T) {
	step := os.Getenv(lockHelperStep)
	if step == "" {
		return
	}
	ctx := context.Background()
	rt := NewRuntime()
	rt.git = gitexec.Program{Bin: os.Getenv(lockHelperGit)}
	repo := os.Getenv(lockHelperRepo)
	if step == "gc" {
		t.Fatalf("RunGC returned in the helper: %v", rt.NewStore(repo, StoreOptions{}).RunGC(ctx, ""))
	}
	m := rt.NewMaintainer(repo)
	if _, err := m.LockExclusive(ctx, time.Minute); err != nil {
		t.Fatal(err)
	}
	t.Fatalf("PackRefs returned in the helper: %v", m.PackRefs(ctx))
}

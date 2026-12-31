package remote

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/config"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
	remoteapp "github.com/osvaldoandrade/ledgerdb/internal/app/remote"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/gitexec"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// Regression tests of what the second review found in this package: a
// fallback push that did not require what the push of go-git requires, a
// fetch lock that held between the fetches of one process only, flush and
// cleanup errors that were dropped.

// testHistory is a bare repository made for one test, with the commits a
// test asked for.
type testHistory struct {
	dir  string
	repo *git.Repository
}

// newTestHistory makes an empty bare repository in a temporary directory of
// t, with origin set to a path nothing is at, which go-git reports as a
// repository it cannot find: the failure the git program may recover.
func newTestHistory(t *testing.T) *testHistory {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "ledger")
	repo, err := git.PlainInit(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	missing := "file://" + filepath.ToSlash(filepath.Join(t.TempDir(), "missing.git"))
	if _, err := repo.CreateRemote(&config.RemoteConfig{Name: OriginName, URLs: []string{missing}}); err != nil {
		t.Fatal(err)
	}
	return &testHistory{dir: dir, repo: repo}
}

// commit stores a commit named message on top of parents and returns its
// hash.
func (h *testHistory) commit(t *testing.T, message string, parents ...plumbing.Hash) plumbing.Hash {
	t.Helper()
	tree, err := objstore.WriteTree(h.repo.Storer, &object.Tree{})
	if err != nil {
		t.Fatal(err)
	}
	who := object.Signature{Name: "t", Email: "t@example.com", When: time.Unix(1_700_000_000, 0).UTC()}
	obj := h.repo.Storer.NewEncodedObject()
	if err := (&object.Commit{Author: who, Committer: who, Message: message, TreeHash: tree, ParentHashes: parents}).Encode(obj); err != nil {
		t.Fatal(err)
	}
	hash, err := h.repo.Storer.SetEncodedObject(obj)
	if err != nil {
		t.Fatal(err)
	}
	return hash
}

// chain stores n commits, each on top of the one before, the first on top
// of base (none for the zero hash), and returns them oldest first.
func (h *testHistory) chain(t *testing.T, name string, n int, base plumbing.Hash) []plumbing.Hash {
	t.Helper()
	hashes := make([]plumbing.Hash, 0, n)
	for i := 0; i < n; i++ {
		var parents []plumbing.Hash
		if !base.IsZero() {
			parents = []plumbing.Hash{base}
		}
		base = h.commit(t, name+" "+string(rune('a'+i)), parents...)
		hashes = append(hashes, base)
	}
	return hashes
}

// TestDescendsFollowsFirstParents is the table of the ancestry check that
// decides whether the fallback push may carry a lease: true where the old
// commit is the tip or on its first-parent chain, false where the two
// parted, are unrelated, meet only through a second parent, or one does
// not read.
func TestDescendsFollowsFirstParents(t *testing.T) {
	t.Parallel()
	h := newTestHistory(t)
	main := h.chain(t, "main", 6, plumbing.ZeroHash)
	side := h.chain(t, "side", 3, main[1])
	other := h.chain(t, "other", 2, plumbing.ZeroHash)
	merge := h.commit(t, "merge", main[5], side[2])
	missing := plumbing.NewHash("00000000000000000000000000000000000000aa")
	cases := []struct {
		name     string
		tip, old plumbing.Hash
		want     bool
	}{
		{"the commit itself", main[3], main[3], true},
		{"its parent", main[3], main[2], true},
		{"its root", main[5], main[0], true},
		{"a descendant is no ancestor", main[2], main[5], false},
		{"a branch that parted, longer on the old side", side[0], main[5], false},
		{"a branch that parted, longer on the tip's side", side[2], main[2], false},
		{"where the branches parted is an ancestor of both", side[2], main[1], true},
		{"unrelated histories", other[1], main[3], false},
		{"reachable through a second parent only", merge, side[2], false},
		{"through the first parent of a merge", merge, main[4], true},
		{"a tip that does not read", missing, main[0], false},
		{"an old commit that does not read", main[5], missing, false},
	}
	for _, tc := range cases {
		if got := descends(h.repo, tc.tip, tc.old); got != tc.want {
			t.Errorf("%s: descends = %v, want %v", tc.name, got, tc.want)
		}
	}
	if got, want := pushLease(h.repo, main[5], main[2]), "--force-with-lease=refs/heads/main:"+main[2].String(); got != want {
		t.Errorf("lease of a descendant = %q, want %q", got, want)
	}
	for name, got := range map[string]string{
		"nothing expected":      pushLease(h.repo, main[5], plumbing.ZeroHash),
		"the branch, no commit": pushLease(h.repo, plumbing.ZeroHash, main[2]),
		"no descendant":         pushLease(h.repo, side[2], main[5]),
	} {
		if got != "" {
			t.Errorf("%s: lease %q, want none: with it git would force the push", name, got)
		}
	}
}

// TestPushMainGivesTheFallbackItsLease checks the push the git program
// makes when go-git could not (here: an origin go-git does not find): it
// requires origin's main to be at the commit the caller expects, as the
// push of go-git does (RequireRemoteRefs), where it pushed without the
// requirement, so that a main that had moved to another ancestor of the
// commit took the push. The requirement is git's --force-with-lease, given
// only for a commit that descends from the expected one, for which it
// forces nothing; a lease that no longer holds is a rejection another pass
// settles.
func TestPushMainGivesTheFallbackItsLease(t *testing.T) {
	t.Parallel()
	h := newTestHistory(t)
	main := h.chain(t, "main", 3, plumbing.ZeroHash)
	side := h.chain(t, "side", 1, main[0])
	local, expected := main[2], main[1]
	push := func(git string, local, expected plumbing.Hash) (Pushed, error) {
		t.Helper()
		ops := objstore.PlatformOps()
		program := gitexec.Program{Bin: git, Env: os.Environ}
		o := &Origin{Git: &program, Ops: &ops}
		return o.PushMain(context.Background(), h.dir, local, expected)
	}
	// args returns the arguments git was started with, from its command on:
	// before it come the settings and the repository the runner gives every
	// call.
	args := func(record string) string {
		t.Helper()
		data, err := os.ReadFile(record)
		if err != nil {
			t.Fatalf("the git program was not started: %v", err)
		}
		all := strings.Join(strings.Fields(string(data)), " ")
		_, command, found := strings.Cut(all, " "+h.dir+" ")
		if !found {
			t.Fatalf("git was not started in the repository: %q", all)
		}
		return command
	}

	accepting, record := gittest.FakeGit(t, "exit 0")
	outcome, err := push(accepting, local, expected)
	if err != nil || !outcome.HasOrigin || outcome.Sent != local {
		t.Fatalf("PushMain through git = %+v, %v", outcome, err)
	}
	if got, want := args(record), "push --porcelain --force-with-lease=refs/heads/main:"+expected.String()+" origin "+local.String()+":refs/heads/main"; got != want {
		t.Fatalf("git was started with %q\n                      want %q", got, want)
	}
	// Nothing expected, and a commit that does not descend from what is
	// expected: no lease, the push git always made.
	for name, pushed := range map[string][2]plumbing.Hash{"nothing expected": {local, plumbing.ZeroHash}, "no descendant": {side[0], main[2]}} {
		accepting, record := gittest.FakeGit(t, "exit 0")
		if _, err := push(accepting, pushed[0], pushed[1]); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got, want := args(record), "push --porcelain origin "+pushed[0].String()+":refs/heads/main"; got != want {
			t.Fatalf("%s: git was started with %q, want %q", name, got, want)
		}
	}

	// Origin's main is elsewhere: git refuses the lease, and the push is a
	// rejection, as the one go-git makes of a required ref that moved.
	stale, _ := gittest.FakeGit(t, `printf '%s\n' 'To origin' '!	`+local.String()+`:refs/heads/main	[rejected] (stale info)' 'Done'
echo 'error: failed to push some refs' >&2
exit 1`)
	outcome, err = push(stale, local, expected)
	if !errors.Is(err, remoteapp.ErrPushRejected) || !outcome.HasOrigin {
		t.Fatalf("PushMain whose lease no longer holds = %+v, %v; want remoteapp.ErrPushRejected", outcome, err)
	}
}

// TestFetchLockOfTheDirectoryHoldsBetweenOrigins checks the lock that puts
// the fetches of a repository in line between processes: it is taken on the
// directory of the packs, with its listing, by whoever fetches, so a second
// holder (another process, or here another open of the directory) waits,
// returns the error of its context when that ends, and takes the lock once
// it is released. The lock of an Origin held only between the fetches of
// one process, while two processes that fetch the same pack expose it to
// readers with half an index.
func TestFetchLockOfTheDirectoryHoldsBetweenOrigins(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows locks no directory: the fetches of two processes are not put in line there")
	}
	t.Parallel()
	ctx := context.Background()
	gitDir := t.TempDir()
	packs := filepath.Join(gitDir, "objects", "pack")
	if err := os.MkdirAll(packs, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(packs, "pack-1.pack"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	listed, release, err := lockPackDir(ctx, gitDir)
	if _, ok := listed["pack-1.pack"]; err != nil || !ok || len(listed) != 1 {
		t.Fatalf("lockPackDir = %v, %v; want the one file of the directory", listed, err)
	}
	waiting, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	started := time.Now()
	if _, _, err := lockPackDir(waiting, gitDir); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a fetch waiting behind another process's: %v; want the error of its context", err)
	}
	if waited := time.Since(started); waited > 5*time.Second {
		t.Fatalf("the waiting fetch returned after %v", waited)
	}
	// A whole fetch waits there too, before it transfers anything.
	h := newTestHistory(t)
	_, held, err := lockPackDir(ctx, h.dir)
	if err != nil {
		t.Fatal(err)
	}
	ops := objstore.PlatformOps()
	o := &Origin{Ops: &ops}
	waiting, cancel = context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	if _, err := o.FetchMain(waiting, h.dir, false, (*os.File).Sync); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("FetchMain while another process fetches: %v; want the error of its context", err)
	}
	held()

	release()
	again, release, err := lockPackDir(ctx, gitDir)
	if err != nil || len(again) != 1 {
		t.Fatalf("the lock once released: %v, %v", again, err)
	}
	release()
	// A repository without the directory is fetched into without the lock.
	if listed, release, err := lockPackDir(ctx, t.TempDir()); err != nil || len(listed) != 0 {
		t.Fatalf("a repository without objects/pack: %v, %v; want nothing listed and no error", listed, err)
	} else {
		release()
	}
}

// TestFlushNewPacksReportsADirectoryItCannotFlush checks that the flush of
// what a fetch wrote fails when the directory of the packs cannot be
// flushed, where it dropped that error, and that a fetch that added nothing
// flushes nothing.
func TestFlushNewPacksReportsADirectoryItCannotFlush(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("a fetch flushes no pack on Windows")
	}
	t.Parallel()
	gitDir := t.TempDir()
	packs := filepath.Join(gitDir, "objects", "pack")
	if err := os.MkdirAll(packs, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"pack-old.pack", "pack-old.idx"} {
		if err := os.WriteFile(filepath.Join(packs, name), []byte("x"), 0o444); err != nil {
			t.Fatal(err)
		}
	}
	before := listPackFiles(gitDir)
	broken := errors.New("device gone")
	var dirs []string
	ops := objstore.PlatformOps()
	ops.FullDir = func(dir string) error {
		dirs = append(dirs, dir)
		return broken
	}
	o := &Origin{Ops: &ops}
	files := 0
	flush := func(*os.File) error { files++; return nil }
	if err := o.flushNewPacks(gitDir, before, flush); err != nil || files != 0 || len(dirs) != 0 {
		t.Fatalf("a fetch that added nothing: %v, %d file(s) and %d directory flush(es); want none", err, files, len(dirs))
	}
	for _, name := range []string{"pack-new.pack", "pack-new.idx", "tmp_pack_1"} {
		if err := os.WriteFile(filepath.Join(packs, name), []byte("x"), 0o444); err != nil {
			t.Fatal(err)
		}
	}
	err := o.flushNewPacks(gitDir, before, flush)
	if !errors.Is(err, broken) || err.Error() != "sync pack directory: device gone" {
		t.Fatalf("flushNewPacks whose directory cannot be flushed: %v; want \"sync pack directory: device gone\"", err)
	}
	if files != 2 || len(dirs) != 1 || dirs[0] != packs {
		t.Fatalf("flushed %d file(s) and the directories %v; want the new pack and its index, then %s", files, dirs, packs)
	}
}

// TestCloneWithSystemGitSaysWhatItCouldNotRemove checks that a clone git
// failed, and whose remains cannot be removed, says so: the error of the
// removal is joined to git's, where it was dropped and the caller was told
// nothing was left at the path.
func TestCloneWithSystemGitSaysWhatItCouldNotRemove(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("needs a directory the test can make read-only for itself")
	}
	t.Parallel()
	parent := filepath.Join(t.TempDir(), "clones")
	if err := os.Mkdir(parent, 0o755); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(parent, "clone")
	// A git that is killed half way: it leaves a directory behind, in a
	// parent that takes no change any more.
	bin, _ := gittest.FakeGit(t, "mkdir -p '"+dst+"/objects' && chmod 555 '"+parent+"'\necho 'fatal: the remote end hung up unexpectedly' >&2\nexit 128")
	t.Cleanup(func() { _ = os.Chmod(parent, 0o755) })
	ops := objstore.PlatformOps()
	program := gitexec.Program{Bin: bin, Env: os.Environ}
	o := &Origin{Git: &program, Ops: &ops}

	err := o.CloneWithSystemGit(context.Background(), "file:///nowhere.git", dst)
	if err == nil || !errors.Is(err, os.ErrPermission) || !strings.Contains(err.Error(), "the remote end hung up unexpectedly") ||
		!strings.Contains(err.Error(), " (remove failed clone: ") || !strings.HasSuffix(err.Error(), ")") {
		t.Fatalf("CloneWithSystemGit that cannot remove what git left: %v; want git's failure with the error of the removal joined to it", err)
	}
	if _, err := os.Stat(dst); err != nil {
		t.Fatalf("what could not be removed is gone: %v", err)
	}
	// With nothing in the way of the removal the error is git's alone.
	if err := os.Chmod(parent, 0o755); err != nil {
		t.Fatal(err)
	}
	failing, _ := gittest.FakeGit(t, "echo 'fatal: nothing there' >&2\nexit 128")
	program.Bin = failing
	err = o.CloneWithSystemGit(context.Background(), "file:///nowhere.git", dst)
	if err == nil || strings.Contains(err.Error(), "remove failed clone") || !strings.Contains(err.Error(), "fatal: nothing there") {
		t.Fatalf("CloneWithSystemGit that fails and cleans up: %v; want git's failure alone", err)
	}
	if _, err := os.Stat(dst); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the failed clone left %s (%v)", dst, err)
	}
}

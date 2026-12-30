package gitrepo

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// maintTestWriteDocs writes count documents through PutTx, into the
// repository store is bound to, and returns the tx bytes keyed by stream
// path.
//
// The documents are doc-<from> to doc-<from+count-1> of collection, in the
// sharded layout, each a single put of {"n":i,"pad":"..."} (i%50 bytes of
// padding, so objects differ in size) without a state entry. Fails the test
// with t.Fatalf on an encoding or write error.
//
// Time: O(c·w) | Space: O(c·x), where c is count, w the cost of one write
// through the store (PutTx) and x the size of one transaction.
func maintTestWriteDocs(t *testing.T, store *Store, collection string, from, count int) map[string][]byte {
	t.Helper()
	written := make(map[string][]byte, count)
	for i := from; i < from+count; i++ {
		tx := domain.Transaction{
			TxID:       fmt.Sprintf("01HMAINT%06d", i),
			Timestamp:  int64(i + 1),
			Collection: collection,
			DocID:      fmt.Sprintf("doc-%04d", i),
			Op:         domain.TxOpPut,
			Snapshot:   []byte(fmt.Sprintf(`{"n":%d,"pad":"%s"}`, i, strings.Repeat("x", i%50))),
		}
		txBytes, err := txv3.Encode(tx)
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		streamPath := domain.StreamPath(domain.StreamLayoutSharded, collection, tx.DocID)
		if _, err := store.PutTx(context.Background(), chain.TxWrite{
			StreamPath: streamPath,
			TxBytes:    txBytes,
			TxHash:     hash.SHA256{}.SumHex(txBytes),
			Tx:         tx,
		}); err != nil {
			t.Fatalf("PutTx %d: %v", i, err)
		}
		written[streamPath] = txBytes
	}
	return written
}

// maintTestGarbage writes unreachable loose blobs with an independent handle,
// like an aborted write would leave behind.
//
// The blobs are "garbage 0" to "garbage <count-1>", each a loose object file
// that no tree references. Fails the test with t.Fatalf when the repository
// does not open or an object cannot be stored.
//
// Time: O(c) | Space: O(1), where c is count: one loose object file each.
func maintTestGarbage(t *testing.T, repoPath string, count int) {
	t.Helper()
	repo, err := git.PlainOpen(repoPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	for i := 0; i < count; i++ {
		obj := repo.Storer.NewEncodedObject()
		obj.SetType(plumbing.BlobObject)
		w, err := obj.Writer()
		if err != nil {
			t.Fatalf("writer: %v", err)
		}
		_, _ = fmt.Fprintf(w, "garbage %d", i)
		_ = w.Close()
		if _, err := repo.Storer.SetEncodedObject(obj); err != nil {
			t.Fatalf("set object: %v", err)
		}
	}
}

// maintTestReadViaCache reads every stream's head tx through the handle rt
// caches, the way a long-lived process (serve, SDK) does.
//
// want maps a stream path to the bytes its HEAD transaction must have (what
// maintTestWriteDocs returns). Fails the test with t.Fatalf when main, a
// HEAD or a transaction cannot be read, or when the bytes differ.
// Concurrency: holds the handle of repoPath for the whole read.
//
// Time: O(p·log p + n·(T + x)) | Space: O(p + T + x), where p is the number
// of files in objects/pack (acquireRepo lists them), n is len(want), T the
// size of the trees on the path to a stream and x the size of a transaction.
func maintTestReadViaCache(t *testing.T, rt *Runtime, repoPath string, want map[string][]byte) {
	t.Helper()
	repo, release, err := rt.acquireRepo(repoPath)
	if err != nil {
		t.Fatalf("acquireRepo: %v", err)
	}
	defer release()
	ref, err := repo.Reference(plumbing.ReferenceName("refs/heads/main"), true)
	if err != nil {
		t.Fatalf("main ref: %v", err)
	}
	commit, err := repo.CommitObject(ref.Hash())
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	tree, err := commit.Tree()
	if err != nil {
		t.Fatalf("tree: %v", err)
	}
	for streamPath, txBytes := range want {
		headFile, err := tree.File(streamPath + "/HEAD")
		if err != nil {
			t.Fatalf("HEAD of %s: %v", streamPath, err)
		}
		head, err := headFile.Contents()
		if err != nil {
			t.Fatalf("read HEAD of %s: %v", streamPath, err)
		}
		txFile, err := tree.File(streamPath + "/" + strings.TrimSpace(head))
		if err != nil {
			t.Fatalf("tx of %s: %v", streamPath, err)
		}
		got, err := txFile.Contents()
		if err != nil {
			t.Fatalf("read tx of %s: %v", streamPath, err)
		}
		if !bytes.Equal([]byte(got), txBytes) {
			t.Fatalf("tx bytes of %s changed after maintenance", streamPath)
		}
	}
}

// TestMaintenanceRunPacksLooseObjectsWithWarmHandle checks a maintenance run
// on a repository with 600 loose garbage objects while testRuntime holds a
// warm handle on it: the run packs the loose objects (none left after a
// geometric repack), fsck passes, and the cached handle still reads every
// document after the repack replaced the packs it had indexed. A full run
// (cruft or full repack) then keeps every document readable, writes keep
// working on packed refs and objects, and the maintenance record reports the
// success.
//
// A long-lived process (serve, the SDK) keeps its handle while maintenance
// runs; a handle that kept stale pack indexes would fail every read after it.
func TestMaintenanceRunPacksLooseObjectsWithWarmHandle(t *testing.T) {
	t.Parallel()
	testutil.RequireGitOnPath(t)
	ctx := context.Background()
	repoDir := t.TempDir()
	store := NewStore(repoDir)
	if err := store.Init(ctx); err != nil {
		t.Fatalf("Init: %v", err)
	}
	docs := maintTestWriteDocs(t, store, "maint", 0, 40)
	maintTestGarbage(t, repoDir, 600)
	maintTestReadViaCache(t, testRuntime, repoDir, docs)

	service := maintenanceapp.NewRunService(repoDir, maintenanceapp.RunPorts{Repo: testRuntime.NewMaintainer(repoDir), Clock: platform.RealClock{}})
	result, err := service.Run(ctx, maintenanceapp.RunOptions{Fsck: true})
	if err != nil {
		t.Fatalf("maintenance run: %v", err)
	}
	if result.Before.LooseObjects < 600 {
		t.Fatalf("expected many loose objects before, got %+v", result.Before)
	}
	if result.Fsck == nil || !result.Fsck.OK {
		t.Fatalf("fsck must pass, got %+v", result.Fsck)
	}
	if result.Strategy == RepackGeometric && result.After.LooseObjects != 0 {
		t.Fatalf("geometric repack must leave no loose objects, got %+v", result.After)
	}
	if result.After.LooseObjects >= result.Before.LooseObjects || result.After.Packs == 0 || result.After.IdxBytes == 0 {
		t.Fatalf("expected loose objects to be packed: before %+v after %+v", result.Before, result.After)
	}
	gitFsck(t, testRuntime, repoDir, "--full")

	// The cached handle now has the pack index loaded; a full repack replaces
	// that pack, so stale indexes must be detected (pack dir stamp).
	maintTestReadViaCache(t, testRuntime, repoDir, docs)
	more := maintTestWriteDocs(t, store, "maint", 40, 10)
	for k, v := range more {
		docs[k] = v
	}
	full, err := service.Run(ctx, maintenanceapp.RunOptions{Full: true})
	if err != nil {
		t.Fatalf("full maintenance run: %v", err)
	}
	if full.Strategy != RepackFullCruft && full.Strategy != RepackFull {
		t.Fatalf("unexpected full strategy %q", full.Strategy)
	}
	if full.Strategy == RepackFullCruft && full.After.LooseObjects != 0 {
		t.Fatalf("cruft repack must leave no loose objects, got %+v", full.After)
	}
	maintTestReadViaCache(t, testRuntime, repoDir, docs)
	gitFsck(t, testRuntime, repoDir, "--full")

	// Writes keep working on top of packed refs and packed objects.
	after := maintTestWriteDocs(t, store, "maint", 50, 3)
	for k, v := range after {
		docs[k] = v
	}
	maintTestReadViaCache(t, testRuntime, repoDir, docs)
	gitFsck(t, testRuntime, repoDir, "--full")

	record, ok, err := testRuntime.NewMaintainer(repoDir).ReadRecord(ctx)
	if err != nil || !ok {
		t.Fatalf("ReadRecord: ok=%v err=%v", ok, err)
	}
	if record.Status != domain.MaintenanceOK || record.Strategy != full.Strategy || record.LastSuccessAt.IsZero() {
		t.Fatalf("unexpected record %+v", record)
	}
}

// TestMaintainerLockExclusiveBlocksWriters checks the maintainer's exclusive
// lock: while it is held a writer's shared lock times out with
// domain.ErrRepoBusy; Unlock releases it and a second Unlock is a no-op;
// a shared lock can then be taken. Maintenance must never repack under a
// write in flight, and a cleanup that unlocks twice must not fail a run.
func TestMaintainerLockExclusiveBlocksWriters(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repoDir := gittest.NewBareRepo(t)
	m := testRuntime.NewMaintainer(repoDir)

	unlock, err := m.LockExclusive(ctx, time.Second)
	if err != nil {
		t.Fatalf("LockExclusive: %v", err)
	}
	if _, err := objstore.LockRepoShared(ctx, repoDir, 30*time.Millisecond); !errors.Is(err, domain.ErrRepoBusy) {
		t.Fatalf("writers must wait for maintenance, got %v", err)
	}
	if err := unlock.Unlock(); err != nil {
		t.Fatalf("Unlock: %v", err)
	}
	if err := unlock.Unlock(); err != nil {
		t.Fatalf("second Unlock must be a no-op: %v", err)
	}
	shared, err := objstore.LockRepoShared(ctx, repoDir, time.Second)
	if err != nil {
		t.Fatalf("shared after unlock: %v", err)
	}
	_ = shared.Unlock()
}

// TestMaintainerRejectsNonRepositoryWithoutSideEffects checks that the
// maintainer refuses a directory that is not a repository even when it lies
// inside one: LockExclusive and PackRefs fail, and no lock file is created
// there. git's discovery would otherwise find the enclosing repository and
// maintain that one instead.
func TestMaintainerRejectsNonRepositoryWithoutSideEffects(t *testing.T) {
	t.Parallel()
	testutil.RequireGitOnPath(t)
	// A plain directory inside another repository must not be resolved to the
	// enclosing repository by git's discovery.
	outer := t.TempDir()
	if out, err := exec.Command("git", "init", "-q", outer).CombinedOutput(); err != nil {
		t.Fatalf("git init: %v: %s", err, out)
	}
	inner := filepath.Join(outer, "not-a-repo")
	if err := os.MkdirAll(inner, 0o755); err != nil {
		t.Fatal(err)
	}
	m := testRuntime.NewMaintainer(inner)
	if _, err := m.LockExclusive(context.Background(), time.Second); err == nil {
		t.Fatal("expected an error for a non-repository path")
	}
	if err := m.PackRefs(context.Background()); err == nil {
		t.Fatal("expected pack-refs to refuse a non-repository path")
	}
	if _, err := os.Stat(filepath.Join(inner, domain.RepoLockFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("no lock file may be created in a non-repository, stat err=%v", err)
	}
}

// TestMaintenanceGitIgnoresRedirectingEnvironment checks that the git the
// maintainer runs works on the repository it was given, whatever GIT_DIR and
// GIT_OBJECT_DIRECTORY say: pack-refs packs the target's refs and leaves the
// repository GIT_DIR names untouched. A shell or a git hook that runs
// ledgerdb may have them exported; obeying them would maintain the wrong
// repository.
func TestMaintenanceGitIgnoresRedirectingEnvironment(t *testing.T) {
	testutil.RequireGitOnPath(t)
	target := t.TempDir()
	store := NewStore(target)
	if err := store.Init(context.Background()); err != nil {
		t.Fatalf("Init: %v", err)
	}
	maintTestWriteDocs(t, store, "env", 0, 1)
	other := gittest.NewBareRepo(t)
	t.Setenv("GIT_DIR", other)
	t.Setenv("GIT_OBJECT_DIRECTORY", filepath.Join(other, "objects"))

	if err := testRuntime.NewMaintainer(target).PackRefs(context.Background()); err != nil {
		t.Fatalf("PackRefs: %v", err)
	}
	packed, err := os.ReadFile(filepath.Join(target, "packed-refs"))
	if err != nil || !strings.Contains(string(packed), "refs/heads/main") {
		t.Fatalf("refs of the requested repository must be packed: %v %q", err, packed)
	}
	if _, err := os.Stat(filepath.Join(other, "packed-refs")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the GIT_DIR repository must be untouched, stat err=%v", err)
	}
}

// TestMaintenanceRecordRoundTrip checks the maintenance record file: there
// is none at first; WriteRecord and ReadRecord then round-trip every field;
// the JSON carries duration_ms (1500, from the start and finish times); and
// no temporary file is left next to it. `ledgerdb doctor` reports it and the
// next failed run carries its LastSuccessAt over: a field lost on the way
// would misreport the state of maintenance.
func TestMaintenanceRecordRoundTrip(t *testing.T) {
	t.Parallel()
	repoDir := gittest.NewBareRepo(t)
	m := testRuntime.NewMaintainer(repoDir)
	if _, ok, err := m.ReadRecord(context.Background()); err != nil || ok {
		t.Fatalf("expected no record yet, ok=%v err=%v", ok, err)
	}
	start := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	record := domain.MaintenanceRecord{
		Version:       maintenanceapp.RecordVersion,
		Status:        domain.MaintenanceFailed,
		Error:         "boom",
		Strategy:      RepackGeometric,
		StartedAt:     start,
		FinishedAt:    start.Add(1500 * time.Millisecond),
		Before:        domain.ObjectStats{LooseObjects: 9, LooseBytes: 90},
		After:         domain.ObjectStats{Packs: 1, PackBytes: 10, IdxBytes: 2},
		FsckRan:       true,
		FsckOK:        false,
		LastSuccessAt: start.Add(-time.Hour),
	}
	if err := m.WriteRecord(context.Background(), record); err != nil {
		t.Fatalf("WriteRecord: %v", err)
	}
	got, ok, err := m.ReadRecord(context.Background())
	if err != nil || !ok {
		t.Fatalf("ReadRecord: ok=%v err=%v", ok, err)
	}
	if !reflect.DeepEqual(got, record) {
		t.Fatalf("round trip mismatch:\n got %+v\nwant %+v", got, record)
	}
	raw, err := os.ReadFile(filepath.Join(repoDir, domain.MaintenanceRecordFile))
	if err != nil || !strings.Contains(string(raw), `"duration_ms": 1500`) {
		t.Fatalf("record file must carry duration_ms, got %v %s", err, raw)
	}
	entries, _ := os.ReadDir(repoDir)
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".tmp") {
			t.Fatalf("temporary file left behind: %s", entry.Name())
		}
	}
}

// TestParseGitVersionAndRepackPlan pins how the installed git picks the
// repack: the major and minor numbers read from `git version` output (with
// Apple's and Windows' suffixes); then, for a full run, a cruft repack from
// git 2.37 and a full repack keeping unreachable objects loose for the
// expiry below it; otherwise a geometric repack from git 2.33 and a plain
// incremental one below; and an error for output that is not git's.
// Machines run a wide range of git versions: a wrong plan would pass a flag
// their git does not have.
func TestParseGitVersionAndRepackPlan(t *testing.T) {
	t.Parallel()
	cases := []struct {
		output     string
		full       bool
		wantMajor  int
		wantMinor  int
		wantPlan   string
		wantSubArg string
	}{
		{"git version 2.50.1 (Apple Git-155)\n", false, 2, 50, RepackGeometric, "--geometric=2"},
		{"git version 2.39.2.windows.1", true, 2, 39, RepackFullCruft, "--cruft"},
		{"git version 2.33.0", false, 2, 33, RepackGeometric, "--geometric=2"},
		{"git version 2.32.7", false, 2, 32, RepackIncremental, "-d"},
		{"git version 2.36.1", true, 2, 36, RepackFull, "--unpack-unreachable=2.weeks.ago"},
		{"git version 3.0.0", false, 3, 0, RepackGeometric, "--geometric=2"},
	}
	for _, tc := range cases {
		version, err := parseGitVersion(tc.output)
		if err != nil {
			t.Fatalf("parseGitVersion(%q): %v", tc.output, err)
		}
		if version.major != tc.wantMajor || version.minor != tc.wantMinor {
			t.Fatalf("parseGitVersion(%q) = %+v", tc.output, version)
		}
		plan, args := repackPlan(version, tc.full, "2.weeks.ago")
		if plan != tc.wantPlan {
			t.Fatalf("repackPlan(%q, full=%v) = %q, want %q", tc.output, tc.full, plan, tc.wantPlan)
		}
		found := false
		for _, arg := range args {
			if strings.HasPrefix(arg, tc.wantSubArg) {
				found = true
			}
		}
		if !found || args[0] != "repack" {
			t.Fatalf("repackPlan(%q) args %v missing %q", tc.output, args, tc.wantSubArg)
		}
	}
	if _, err := parseGitVersion("not git"); err == nil {
		t.Fatal("expected an error for unrecognized output")
	}
}

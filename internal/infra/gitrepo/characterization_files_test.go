package gitrepo

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	truncateapp "github.com/osvaldoandrade/ledgerdb/internal/app/truncate"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// charSameRecord compares two maintenance records; times must be the same
// instant.
func charSameRecord(got, want domain.MaintenanceRecord) bool {
	return got.Version == want.Version && got.Status == want.Status && got.Error == want.Error &&
		got.Strategy == want.Strategy && got.Before == want.Before && got.After == want.After &&
		got.FsckRan == want.FsckRan && got.FsckOK == want.FsckOK &&
		got.StartedAt.Equal(want.StartedAt) && got.FinishedAt.Equal(want.FinishedAt) &&
		got.LastSuccessAt.Equal(want.LastSuccessAt)
}

// TestCharacterizationMaintenanceRecordBytes pins the maintenance record
// file: its name, that it sits in the git directory (not in the tree), and
// its bytes for a record with every field set and for the zero record.
//
//   - JSON indented by two spaces with a final newline, keys in this order.
//   - Times in UTC; duration_ms is finished minus started, whole milliseconds.
//   - error, strategy, fsck, last_success_at and pending_objects are left out
//     when empty, so their absence must keep reading as empty.
//   - The file is created owner-only (0600), through a temporary file that is
//     not left behind.
//
// Other tools read this file (maintenanceRecordJSON, its format, promises
// that fields are only ever added): a refactor of the record breaks them by
// renaming or reordering a key, or by changing the time format.
func TestCharacterizationMaintenanceRecordBytes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	// 10:00 at UTC-3 is 13:00 UTC.
	started := time.Date(2026, 12, 1, 10, 0, 0, 0, time.FixedZone("", -3*3600))
	full := domain.MaintenanceRecord{
		Version:       1,
		Status:        "failed",
		Error:         "maintenance repack: boom",
		Strategy:      "geometric",
		StartedAt:     started,
		FinishedAt:    started.Add(1500*time.Millisecond + 999*time.Microsecond),
		Before:        domain.ObjectStats{LooseObjects: 9, LooseBytes: 90, Packs: 3, PackBytes: 300, IdxBytes: 30, PendingObjects: 12},
		After:         domain.ObjectStats{Packs: 1, PackBytes: 10, IdxBytes: 2},
		FsckRan:       true,
		FsckOK:        false,
		LastSuccessAt: started.Add(-time.Hour),
	}
	const fullBytes = `{
  "version": 1,
  "status": "failed",
  "error": "maintenance repack: boom",
  "strategy": "geometric",
  "started_at": "2026-12-01T13:00:00Z",
  "finished_at": "2026-12-01T13:00:01.500999Z",
  "duration_ms": 1500,
  "before": {
    "loose_objects": 9,
    "loose_bytes": 90,
    "packs": 3,
    "pack_bytes": 300,
    "idx_bytes": 30,
    "pending_objects": 12
  },
  "after": {
    "loose_objects": 0,
    "loose_bytes": 0,
    "packs": 1,
    "pack_bytes": 10,
    "idx_bytes": 2
  },
  "fsck": {
    "ok": false
  },
  "last_success_at": "2026-12-01T12:00:00Z"
}
`
	const zeroBytes = `{
  "version": 0,
  "status": "",
  "started_at": "0001-01-01T00:00:00Z",
  "finished_at": "0001-01-01T00:00:00Z",
  "duration_ms": 0,
  "before": {
    "loose_objects": 0,
    "loose_bytes": 0,
    "packs": 0,
    "pack_bytes": 0,
    "idx_bytes": 0
  },
  "after": {
    "loose_objects": 0,
    "loose_bytes": 0,
    "packs": 0,
    "pack_bytes": 0,
    "idx_bytes": 0
  }
}
`
	// A bare repository is its own git directory; a checkout keeps the
	// record in .git, next to the refs.
	bare, checkout := gittest.NewBareRepo(t), t.TempDir()
	if _, err := git.PlainInit(checkout, false); err != nil {
		t.Fatalf("init checkout: %v", err)
	}
	for _, where := range []struct{ repo, gitDir string }{{bare, bare}, {checkout, filepath.Join(checkout, ".git")}} {
		before := charListing(t, where.gitDir)
		maintainer := testRuntime.NewMaintainer(where.repo)
		if record, ok, err := maintainer.ReadRecord(ctx); err != nil || ok || !charSameRecord(record, domain.MaintenanceRecord{}) {
			t.Fatalf("ReadRecord before any run = %+v, %v, %v", record, ok, err)
		}
		for _, tc := range []struct {
			record domain.MaintenanceRecord
			bytes  string
		}{{full, fullBytes}, {domain.MaintenanceRecord{}, zeroBytes}} {
			if err := maintainer.WriteRecord(ctx, tc.record); err != nil {
				t.Fatalf("WriteRecord: %v", err)
			}
			if got := charReadFile(t, where.gitDir, "ledgerdb-maintenance.json"); got != tc.bytes {
				t.Fatalf("ledgerdb-maintenance.json holds %q, want %q", got, tc.bytes)
			}
			got, ok, err := maintainer.ReadRecord(ctx)
			if err != nil || !ok || !charSameRecord(got, tc.record) {
				t.Fatalf("ReadRecord = %+v, %v, %v; want %+v", got, ok, err, tc.record)
			}
		}
		// The record is the one file that was added.
		want := append(append([]string{}, before...), "ledgerdb-maintenance.json")
		sort.Strings(want)
		gittest.EqualStrings(t, "git directory after WriteRecord", charListing(t, where.gitDir), want)
		if runtime.GOOS != "windows" {
			if got, want := charFileMode(t, where.gitDir, "ledgerdb-maintenance.json"), charModeOf(t, 0o600); got != want {
				t.Fatalf("ledgerdb-maintenance.json has mode %v, want %v", got, want)
			}
		}
	}
	if domain.MaintenanceRecordFile != "ledgerdb-maintenance.json" {
		t.Fatalf("MaintenanceRecordFile = %q", domain.MaintenanceRecordFile)
	}

	// Older and newer writers: missing keys read as empty, unknown keys are
	// ignored; a file that is not JSON is an error, not "never ran".
	recordPath := filepath.Join(bare, "ledgerdb-maintenance.json")
	if err := os.WriteFile(recordPath, []byte(`{"version": 1, "status": "ok", "added_by_a_later_release": {"x": 1}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	got, ok, err := testRuntime.NewMaintainer(bare).ReadRecord(ctx)
	if err != nil || !ok || !charSameRecord(got, domain.MaintenanceRecord{Version: 1, Status: "ok"}) {
		t.Fatalf("ReadRecord of a partial record = %+v, %v, %v", got, ok, err)
	}
	for _, damaged := range []string{"", "{", "not json"} {
		if err := os.WriteFile(recordPath, []byte(damaged), 0o600); err != nil {
			t.Fatal(err)
		}
		got, ok, err := testRuntime.NewMaintainer(bare).ReadRecord(ctx)
		if err == nil || ok || !strings.HasPrefix(err.Error(), "parse maintenance record: ") || !charSameRecord(got, domain.MaintenanceRecord{}) {
			t.Fatalf("ReadRecord of %q = %+v, %v, %v", damaged, got, ok, err)
		}
	}
}

// TestCharacterizationMaintenanceRunWritesRecord pins the record a real
// maintenance run leaves behind: where it is, exactly which keys it has, and
// the values that do not depend on the installed git (the version, the
// status, the times of the injected clock and the duration between them, the
// counts of the packs the writes made).
//
// The encoding is pinned by TestCharacterizationMaintenanceRecordBytes. This
// test pins that the run fills the record (start and end from the injected
// clock, last success, fsck) and that the adapter counts what the writes
// left: one pack per write, nothing loose.
func TestCharacterizationMaintenanceRunWritesRecord(t *testing.T) {
	t.Parallel()
	rt := requireGit(t)
	ctx := context.Background()
	_, repo := charRepoWithDocs(t, rt, "a", "b", "c")

	// A clock that advances a quarter of a second each time it is read.
	clock := charTickingClock(250 * time.Millisecond)
	service := maintenanceapp.NewRunService(repo, maintenanceapp.RunPorts{Repo: rt.NewMaintainer(repo), Clock: clock})
	result, err := service.Run(ctx, maintenanceapp.RunOptions{Fsck: true})
	if err != nil {
		t.Fatalf("maintenance run: %v", err)
	}
	// The run starts at the first reading of its clock and ends at a later
	// one, whichever that is.
	first := time.Unix(1_700_000_000, 0).Add(250 * time.Millisecond)
	elapsed := result.FinishedAt.Sub(first)
	if !result.StartedAt.Equal(first) || elapsed <= 0 || elapsed%(250*time.Millisecond) != 0 ||
		elapsed > time.Duration(clock.Readings())*250*time.Millisecond {
		t.Fatalf("the run started at %v and finished at %v; want readings of its clock, the first being %v",
			result.StartedAt, result.FinishedAt, first)
	}

	var record map[string]json.RawMessage
	if err := json.Unmarshal([]byte(charReadFile(t, repo, "ledgerdb-maintenance.json")), &record); err != nil {
		t.Fatalf("record is not a JSON object: %v", err)
	}
	keys := func(object map[string]json.RawMessage) []string {
		names := make([]string, 0, len(object))
		for name := range object {
			names = append(names, name)
		}
		sort.Strings(names)
		return names
	}
	gittest.EqualStrings(t, "keys of the record of a successful run with fsck", keys(record), []string{
		"after", "before", "duration_ms", "finished_at", "fsck", "last_success_at", "started_at", "status", "strategy", "version",
	})
	// Times are written in UTC with the digits they have; the duration is the
	// whole milliseconds between start and end.
	finished := result.FinishedAt.UTC().Format(time.RFC3339Nano)
	for key, want := range map[string]string{
		"version":         `1`,
		"status":          `"ok"`,
		"strategy":        `"` + result.Strategy + `"`,
		"started_at":      `"2023-11-14T22:13:20.25Z"`,
		"finished_at":     `"` + finished + `"`,
		"last_success_at": `"` + finished + `"`,
		"duration_ms":     strconv.FormatInt(elapsed.Milliseconds(), 10),
	} {
		if got := string(record[key]); got != want {
			t.Errorf("record[%q] = %s, want %s", key, got, want)
		}
	}
	if result.Strategy != RepackGeometric && result.Strategy != RepackIncremental {
		t.Fatalf("strategy of a run that is not full = %q", result.Strategy)
	}
	var fsck map[string]json.RawMessage
	if err := json.Unmarshal(record["fsck"], &fsck); err != nil || len(fsck) != 1 || string(fsck["ok"]) != "true" {
		t.Fatalf("record[fsck] = %s (%v), want {\"ok\": true}", record["fsck"], err)
	}
	counts := map[string]map[string]int64{}
	for _, side := range []string{"before", "after"} {
		var raw map[string]json.RawMessage
		if err := json.Unmarshal(record[side], &raw); err != nil {
			t.Fatalf("record[%s]: %v", side, err)
		}
		// pending_objects, the last key in this order, is there only when
		// it is not zero.
		names := keys(raw)
		if pending, ok := raw["pending_objects"]; ok {
			if string(pending) == "0" {
				t.Fatalf("record[%s] writes a zero pending_objects", side)
			}
			names = names[:len(names)-1]
		}
		gittest.EqualStrings(t, "keys of record."+side, names, []string{"idx_bytes", "loose_bytes", "loose_objects", "pack_bytes", "packs"})
		counts[side] = map[string]int64{}
		for name, value := range raw {
			var n int64
			if err := json.Unmarshal(value, &n); err != nil {
				t.Fatalf("record[%s][%s] = %s: %v", side, name, value, err)
			}
			counts[side][name] = n
		}
	}
	// Three writes: three packs of 17 objects each (see the write test), so
	// 34 objects outside the largest pack, and nothing loose.
	before := counts["before"]
	if before["packs"] != 3 || before["loose_objects"] != 0 || before["loose_bytes"] != 0 || before["pending_objects"] != 34 {
		t.Fatalf("record.before = %v, want 3 packs, nothing loose, 34 pending objects", before)
	}
	after := counts["after"]
	if after["loose_objects"] != 0 || after["packs"] < 1 || after["packs"] > 3 {
		t.Fatalf("record.after = %v", after)
	}

	got, ok, err := rt.NewMaintainer(repo).ReadRecord(ctx)
	want := domain.MaintenanceRecord{
		Version: 1, Status: "ok", Strategy: result.Strategy,
		StartedAt: result.StartedAt, FinishedAt: result.FinishedAt, LastSuccessAt: result.FinishedAt,
		Before: result.Before, After: result.After, FsckRan: true, FsckOK: true,
	}
	if err != nil || !ok || !charSameRecord(got, want) {
		t.Fatalf("ReadRecord = %+v, %v, %v; want %+v", got, ok, err, want)
	}
}

// TestCharacterizationLockFilesNamesAndLocation pins the two lock files this
// package creates: ledgerdb.lock (every writer and maintenance) and
// ledgerdb-compact.lock (pack compaction). Both are empty files in the git
// directory (the repository itself when bare, .git in a checkout), created
// on first use and never removed: they are targets of an advisory lock, not
// markers, so their presence says nothing about a lock being held.
//
// Processes of other releases lock the same files to exclude each other: a
// refactor that renames or moves one, or that deletes it on unlock, lets
// maintenance of one release run during a write of another.
func TestCharacterizationLockFilesNamesAndLocation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	bare, checkout := gittest.NewBareRepo(t), t.TempDir()
	if _, err := git.PlainInit(checkout, false); err != nil {
		t.Fatalf("init checkout: %v", err)
	}
	if domain.RepoLockFile != "ledgerdb.lock" {
		t.Fatalf("RepoLockFile = %q", domain.RepoLockFile)
	}
	for _, where := range []struct{ repo, gitDir string }{{bare, bare}, {checkout, filepath.Join(checkout, ".git")}} {
		before := charListing(t, where.gitDir)

		shared, err := objstore.LockRepoShared(ctx, where.repo, time.Second)
		if err != nil {
			t.Fatalf("LockRepoShared: %v", err)
		}
		// Held shared: an exclusive lock with no time to wait is refused at
		// once, with the sentinel itself.
		if _, err := objstore.LockRepoExclusive(ctx, where.repo, 0); err != domain.ErrRepoBusy {
			t.Fatalf("LockRepoExclusive while held shared: %v, want ErrRepoBusy itself", err)
		}
		if err := shared.Unlock(); err != nil {
			t.Fatalf("Unlock: %v", err)
		}
		if err := shared.Unlock(); err != nil {
			t.Fatalf("second Unlock must do nothing: %v", err)
		}

		compaction, ok, err := objstore.TryCompactionLock(where.gitDir)
		if err != nil || !ok {
			t.Fatalf("tryCompactionLock: %v, %v", ok, err)
		}
		if _, ok, err := objstore.TryCompactionLock(where.gitDir); err != nil || ok {
			t.Fatalf("second tryCompactionLock while the first is held: %v, %v", ok, err)
		}
		// The compaction lock is independent of the repository lock.
		exclusive, err := objstore.LockRepoExclusive(ctx, where.repo, 0)
		if err != nil {
			t.Fatalf("LockRepoExclusive while compaction is locked: %v", err)
		}
		if err := exclusive.Unlock(); err != nil {
			t.Fatalf("Unlock: %v", err)
		}
		_ = compaction.Release()

		want := append(append([]string{}, before...), "ledgerdb.lock", "ledgerdb-compact.lock")
		sort.Strings(want)
		gittest.EqualStrings(t, "git directory after locking and unlocking", charListing(t, where.gitDir), want)
		for _, name := range []string{"ledgerdb.lock", "ledgerdb-compact.lock"} {
			if got := charReadFile(t, where.gitDir, name); got != "" {
				t.Fatalf("%s holds %q, want an empty file", name, got)
			}
		}
	}
	if entries := charListing(t, checkout); entries[0] != ".git/" || strings.Contains(strings.Join(entries, "\n"), "\nledgerdb") {
		t.Fatalf("a lock file was created outside .git: %v", entries)
	}

	// A path that does not exist cannot be locked; the error names the lock.
	_, err := objstore.LockRepoShared(ctx, filepath.Join(bare, "missing"), time.Second)
	if !errors.Is(err, os.ErrNotExist) || !strings.HasPrefix(err.Error(), "open repository lock: ") {
		t.Fatalf("LockRepoShared of a missing path: %v", err)
	}
	// A wait that the context ends returns the context's error, not busy.
	held, err := objstore.LockRepoExclusive(ctx, bare, time.Second)
	if err != nil {
		t.Fatalf("LockRepoExclusive: %v", err)
	}
	waiting, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	if _, err := objstore.LockRepoShared(waiting, bare, time.Minute); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("LockRepoShared with a context that ends first: %v", err)
	}
	if err := held.Unlock(); err != nil {
		t.Fatalf("Unlock: %v", err)
	}
}

// TestCharacterizationCheckoutKeepsGitFilesInDotGit pins where a repository
// that is a checkout (a directory with .git inside) gets its files: every
// git file a write creates goes below .git, exactly as in a bare repository,
// while db.yaml and collections/ sit at the repository path itself, outside
// .git.
//
// LedgerDB creates bare repositories, but opens checkouts too: a refactor of
// how the git directory is resolved breaks them by writing the pack, the
// reflog or the lock to the wrong one of the two directories.
func TestCharacterizationCheckoutKeepsGitFilesInDotGit(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	checkout := t.TempDir()
	if _, err := git.PlainInit(checkout, false); err != nil {
		t.Fatalf("init checkout: %v", err)
	}
	gitDir := filepath.Join(checkout, ".git")
	before := charListing(t, gitDir)

	store := NewStore(checkout)
	tx := putTxDoc("checkout", 1)
	result, err := store.PutTx(ctx, buildTxWrite(t, "documents/users/DOC_checkout", tx))
	if err != nil {
		t.Fatalf("PutTx into a checkout: %v", err)
	}
	if err := store.WriteManifest(ctx, domain.Manifest{Version: 2, Name: "checkout"}); err != nil {
		t.Fatalf("WriteManifest: %v", err)
	}
	if err := store.WriteSchema(ctx, "users", []byte(`{}`), nil); err != nil {
		t.Fatalf("WriteSchema: %v", err)
	}

	want := append(append([]string{}, before...),
		"ledgerdb.lock", "logs/", "logs/refs/", "logs/refs/heads/", "logs/refs/heads/main", "refs/heads/main")
	sort.Strings(want)
	gittest.EqualStrings(t, ".git after a write", charListing(t, gitDir), want)
	if packs := charPacks(t, gitDir); len(packs) != 1 {
		t.Fatalf(".git/objects/pack holds %d packs after one write", len(packs))
	}
	var outside []string
	for _, name := range charListing(t, checkout) {
		if !strings.HasPrefix(name, ".git/") {
			outside = append(outside, name)
		}
	}
	gittest.EqualStrings(t, "checkout outside .git", outside, []string{
		"collections/", "collections/users/", "collections/users/schema.json", "db.yaml",
	})

	if head, err := ReadMainHead(checkout); err != nil || head != result.CommitHash {
		t.Fatalf("ReadMainHead = %q, %v; want %s", head, err, result.CommitHash)
	}
	status, err := store.LoadStatus(ctx)
	if err != nil || status.IsBare || !status.HasHead || status.HeadHash != result.CommitHash || !status.HasManifest {
		t.Fatalf("LoadStatus of a checkout = %+v, %v", status, err)
	}
	// The size of a checkout is the size of .git: db.yaml and collections/
	// are not counted, though they are for a bare repository.
	var inGit int64
	err = filepath.WalkDir(gitDir, func(_ string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil || entry.IsDir() {
			return walkErr
		}
		info, err := entry.Info()
		inGit += info.Size()
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if size, err := store.RepoDiskBytes(ctx); err != nil || size != inGit {
		t.Fatalf("RepoDiskBytes of a checkout = %d, %v; want the %d bytes of .git", size, err, inGit)
	}
}

// TestCharacterizationVerifiedRefsOnDisk pins the refs an incremental
// integrity verification leaves: refs/ledgerdb/verified, and
// refs/ledgerdb/verified-deep for a deep one, each a loose ref file holding
// the verified commit, with a reflog whose message is "ledgerdb: integrity
// verified". They are outside refs/heads, so they are not branches, and they
// are the only refs besides HEAD and main.
//
// A later verification reads these refs to know where to resume: a refactor
// that renames the namespace, or that stops recording the move, makes every
// run verify everything again or, worse, skip what was never verified.
func TestCharacterizationVerifiedRefsOnDisk(t *testing.T) {
	t.Parallel()
	started := time.Now()
	ctx := context.Background()
	store, repo := charRepoWithDocs(t, testRuntime, "a", "b")
	main := charReadMain(t, repo).hash.String()
	verify := integrityapp.NewVerifyService(repo, store, chain.Codecs{Decoder: txv3.Decoder{}, Hasher: hash.SHA256{}, Patcher: jsonpatch.Patcher{}})

	for _, run := range []struct {
		deep bool
		ref  string
	}{{false, "refs/ledgerdb/verified"}, {true, "refs/ledgerdb/verified-deep"}} {
		if got, err := store.ReadLedgerRef(ctx, run.ref); err != nil || got != "" {
			t.Fatalf("ReadLedgerRef(%s) before any verification = %q, %v", run.ref, got, err)
		}
		result, err := verify.Verify(ctx, integrityapp.VerifyOptions{Incremental: true, Deep: run.deep})
		if err != nil || len(result.Issues) != 0 {
			t.Fatalf("Verify: %+v, %v", result, err)
		}
		if result.VerifiedRef != run.ref || !result.RefUpdated || result.Commit != main {
			t.Fatalf("Verify = %+v; want ref %s moved to %s", result, run.ref, main)
		}
		if got := charReadFile(t, repo, run.ref); got != main+"\n" {
			t.Fatalf("%s holds %q, want %q", run.ref, got, main+"\n")
		}
		if got, err := store.ReadLedgerRef(ctx, run.ref); err != nil || got != main {
			t.Fatalf("ReadLedgerRef(%s) = %q, %v", run.ref, got, err)
		}
		moves := charReflog(t, repo, run.ref, started)
		if len(moves) != 1 || moves[0] != (charRefMove{from: charZeroHash, to: main, message: "ledgerdb: integrity verified"}) {
			t.Fatalf("reflog of %s = %+v", run.ref, moves)
		}
		// Nothing changed since: the ref stays, and its reflog too.
		again, err := verify.Verify(ctx, integrityapp.VerifyOptions{Incremental: true, Deep: run.deep})
		if err != nil || again.RefUpdated || again.BaseCommit != main {
			t.Fatalf("second Verify = %+v, %v", again, err)
		}
		if moves := charReflog(t, repo, run.ref, started); len(moves) != 1 {
			t.Fatalf("reflog of %s after a second verification = %+v", run.ref, moves)
		}
	}
	gittest.EqualStrings(t, "refs after both verifications", charRefs(t, repo), []string{
		"HEAD -> refs/heads/main",
		"refs/heads/main " + main,
		"refs/ledgerdb/verified " + main,
		"refs/ledgerdb/verified-deep " + main,
	})
	if integrityapp.VerifiedRef != "refs/ledgerdb/verified" || integrityapp.VerifiedDeepRef != "refs/ledgerdb/verified-deep" {
		t.Fatalf("verified refs are %q and %q", integrityapp.VerifiedRef, integrityapp.VerifiedDeepRef)
	}
}

// charTruncateBranches matches the two branches of a truncate; the second
// group is the UTC time, to the second, that both carry. It is compiled once
// and only read (a Regexp is safe for concurrent use).
var charTruncateBranches = regexp.MustCompile(`^refs/heads/ledgerdb-(backup-pretruncate|truncated)-([0-9]{8}T[0-9]{6}Z)$`)

// charTruncatePlan returns a plan with every optional part set (a threshold
// and a collection) over two streams, the one charTruncateMessage records.
// It returns a new value on every call, so no test sees what another did to
// its streams.
func charTruncatePlan() truncateapp.TruncatePlan {
	return truncateapp.TruncatePlan{
		ThresholdTimestamp: 1_700_000_000_000_002_000,
		ThresholdTxID:      "01CHARTX000000000000000002",
		Collection:         "users",
		Streams: []truncateapp.TruncateStreamPlan{
			{StreamPath: "documents/users/DOC_a", KeptTx: 1, DroppedTx: 2},
			{StreamPath: "documents/users/DOC_b", KeptTx: 3, DroppedTx: 0},
		},
	}
}

// charTruncateMessage is the message of the commit that records
// charTruncatePlan, word for word.
const charTruncateMessage = `ledgerdb truncate plan (no data removed)

This commit only records the plan below. History on main is unchanged
and every transaction is still present.

before tx_id: 01CHARTX000000000000000002
before timestamp: 1700000000000002000
collection: users
streams affected: 2
kept tx: 4, tx a future compaction would drop: 2
`

// TestCharacterizationTruncateBranchesOnDisk pins what a truncate leaves:
// two branches named after the same UTC second,
// refs/heads/ledgerdb-backup-pretruncate-<time> at main and
// refs/heads/ledgerdb-truncated-<time> at a new commit that records the plan,
// each with a reflog line of its own; main and its reflog do not move.
//
// The plan commit is written by `git commit-tree`: it is a loose object, its
// author and committer are ledgerdb <ledgerdb@local>, and its message is the
// plan, word for word.
//
// Looks like a bug, pinned: unlike the commits of transactions, which are
// always in UTC, the plan commit carries the time zone of the machine (git
// is not given a date).
//
// The branch names are what an operator looks for after a truncate, and
// what backups carry: a refactor breaks them by changing the time format,
// by using two different times, or by building the message another way.
func TestCharacterizationTruncateBranchesOnDisk(t *testing.T) {
	t.Parallel()
	rt := requireGit(t)
	started := time.Now()
	ctx := context.Background()
	store, repo := charRepoWithDocs(t, rt, "a", "b")
	main := charReadMain(t, repo)
	mainReflog := charReflog(t, repo, "refs/heads/main", started)
	listing := charListing(t, repo)
	if runtime.GOOS != "windows" {
		// For git: a zone five hours behind UTC, whatever zone the machine
		// is in.
		gitSetenv(rt, "TZ=LDB5")
	}

	execution, err := store.Truncate(ctx, charTruncatePlan(), "")
	if err != nil {
		t.Fatalf("Truncate: %v", err)
	}
	backup := charTruncateBranches.FindStringSubmatch(execution.BackupBranch)
	truncated := charTruncateBranches.FindStringSubmatch(execution.NewBranch)
	if backup == nil || truncated == nil || backup[1] != "backup-pretruncate" || truncated[1] != "truncated" || backup[2] != truncated[2] {
		t.Fatalf("branches %q and %q: want ledgerdb-backup-pretruncate-<time> and ledgerdb-truncated-<time> with one time", execution.BackupBranch, execution.NewBranch)
	}
	stamp, err := time.Parse("20060102T150405Z", backup[2])
	if err != nil || stamp.Before(started.Add(-2*time.Second)) || stamp.After(time.Now().Add(2*time.Second)) {
		t.Fatalf("branch time %q (%v) is not the UTC time of the truncate", backup[2], err)
	}
	if !plumbing.IsHash(execution.PlanCommit) || execution.PlanCommit == main.hash.String() {
		t.Fatalf("plan commit %q", execution.PlanCommit)
	}

	gittest.EqualStrings(t, "refs after truncate", charRefs(t, repo), []string{
		"HEAD -> refs/heads/main",
		execution.BackupBranch + " " + main.hash.String(),
		execution.NewBranch + " " + execution.PlanCommit,
		"refs/heads/main " + main.hash.String(),
	})
	for ref, want := range map[string]charRefMove{
		execution.BackupBranch: {from: charZeroHash, to: main.hash.String(), message: "ledgerdb truncate: safety branch"},
		execution.NewBranch:    {from: charZeroHash, to: execution.PlanCommit, message: "ledgerdb truncate: plan recorded (no data removed)"},
	} {
		if moves := charReflog(t, repo, ref, started); len(moves) != 1 || moves[0] != want {
			t.Fatalf("reflog of %s = %+v, want %+v", ref, moves, want)
		}
	}
	if moves := charReflog(t, repo, "refs/heads/main", started); len(moves) != len(mainReflog) {
		t.Fatalf("truncate wrote to the reflog of main: %+v", moves)
	}

	// The repository gained the two branches, their reflogs and one loose
	// object, the plan commit.
	backupName, truncatedName := strings.TrimPrefix(execution.BackupBranch, "refs/heads/"), strings.TrimPrefix(execution.NewBranch, "refs/heads/")
	id := execution.PlanCommit
	want := append(append([]string{}, listing...),
		"logs/refs/heads/"+backupName, "logs/refs/heads/"+truncatedName,
		"refs/heads/"+backupName, "refs/heads/"+truncatedName,
		"objects/"+id[:2]+"/", "objects/"+id[:2]+"/"+id[2:])
	sort.Strings(want)
	gittest.EqualStrings(t, "repository directory after truncate", charListing(t, repo), want)

	opened, err := git.PlainOpen(repo)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := opened.CommitObject(plumbing.NewHash(execution.PlanCommit))
	if err != nil {
		t.Fatalf("read plan commit: %v", err)
	}
	if plan.Message != charTruncateMessage {
		t.Fatalf("plan commit message:\n%q\nwant:\n%q", plan.Message, charTruncateMessage)
	}
	if plan.TreeHash != main.commit.TreeHash || len(plan.ParentHashes) != 1 || plan.ParentHashes[0] != main.hash {
		t.Fatalf("plan commit has tree %s and parents %v, want the tree of main and main", plan.TreeHash, plan.ParentHashes)
	}
	if plan.Author.Name != "ledgerdb" || plan.Author.Email != "ledgerdb@local" ||
		plan.Committer.Name != "ledgerdb" || plan.Committer.Email != "ledgerdb@local" {
		t.Fatalf("plan commit by %s / %s", plan.Author.String(), plan.Committer.String())
	}
	if runtime.GOOS != "windows" {
		_, authorOffset := plan.Author.When.Zone()
		_, committerOffset := plan.Committer.When.Zone()
		if authorOffset != -5*3600 || committerOffset != -5*3600 {
			t.Fatalf("plan commit zone offsets %d s / %d s, want the zone of the machine (TZ, -5 h)", authorOffset, committerOffset)
		}
	}
}

// TestCharacterizationTruncateWithoutGit pins truncate on a machine without
// the git program: it still succeeds, but records no plan. The "truncated"
// branch points at main itself and the execution has no plan commit.
//
// The test hides git by emptying PATH, which is all Truncate looks at.
func TestCharacterizationTruncateWithoutGit(t *testing.T) {
	ctx := context.Background()
	store, repo := charRepoWithDocs(t, testRuntime, "a")
	main := charReadMain(t, repo).hash.String()
	listing := charListing(t, repo)
	t.Setenv("PATH", "")

	execution, err := store.Truncate(ctx, charTruncatePlan(), "")
	if err != nil {
		t.Fatalf("Truncate without git: %v", err)
	}
	if execution.PlanCommit != "" || !charTruncateBranches.MatchString(execution.BackupBranch) || !charTruncateBranches.MatchString(execution.NewBranch) {
		t.Fatalf("execution without git = %+v; want two branches and no plan commit", execution)
	}
	gittest.EqualStrings(t, "refs after truncate without git", charRefs(t, repo), []string{
		"HEAD -> refs/heads/main",
		execution.BackupBranch + " " + main,
		execution.NewBranch + " " + main,
		"refs/heads/main " + main,
	})
	// No object was written: only the two branches and their reflogs.
	if got := len(charListing(t, repo)); got != len(listing)+4 {
		t.Fatalf("truncate without git added %d entries to the repository directory, want 4", got-len(listing))
	}
}

// TestCharacterizationTruncateMessage pins the message of the plan commit for
// a plan without the optional parts: the lines of a threshold and of a
// collection are left out, the totals are always there.
func TestCharacterizationTruncateMessage(t *testing.T) {
	t.Parallel()
	const want = `ledgerdb truncate plan (no data removed)

This commit only records the plan below. History on main is unchanged
and every transaction is still present.

streams affected: 0
kept tx: 0, tx a future compaction would drop: 0
`
	if got := buildTruncateMessage(truncateapp.TruncatePlan{}); got != want {
		t.Fatalf("message of an empty plan:\n%q\nwant:\n%q", got, want)
	}
	if got := buildTruncateMessage(charTruncatePlan()); got != charTruncateMessage {
		t.Fatalf("message of a full plan:\n%q\nwant:\n%q", got, charTruncateMessage)
	}
}

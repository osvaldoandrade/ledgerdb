package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	remoteapp "github.com/osvaldoandrade/ledgerdb/internal/app/remote"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/canonicaljson"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// streamFiles returns the transactions of the stream of users/id in the
// repository of store, by content hash, and fails the test when the stream
// cannot be read.
func streamFiles(t *testing.T, store *Store, id string) map[string]bool {
	t.Helper()
	blobs, err := store.LoadStreamTxs(context.Background(), domain.StreamPath(domain.StreamLayoutSharded, "users", id))
	if err != nil {
		t.Fatalf("LoadStreamTxs(%s): %v", id, err)
	}
	files := make(map[string]bool, len(blobs))
	for _, blob := range blobs {
		files[domain.TxHash(blob.Bytes)] = true
	}
	if len(files) != len(blobs) {
		t.Fatalf("the stream of %s holds %d files of %d contents", id, len(blobs), len(files))
	}
	return files
}

// TestPutTxNeverReplacesATransactionFile sends the store two append-mode
// writes of one document whose transactions have one timestamp and one
// operation, and so one file name: the second one chained to the first, as
// a writer that read the head and then met a clock that had not moved
// builds it. The store must refuse the second as a write on a stream that
// moved, and keep the first: it used to put the second blob at the path of
// the first, acknowledge both, and leave a stream whose one transaction
// named a parent that was no longer there, which broke the log, the revert,
// the snapshot and the verification of the document. The same holds for a
// file that is not the head, and none of it for the amend mode, whose one
// file is replaced by design.
func TestPutTxNeverReplacesATransactionFile(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rt := newTestRuntime(t)
	repo := t.TempDir()
	store := rt.NewStore(repo, StoreOptions{Durability: domain.DurabilityRelaxed})
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	stream := domain.StreamPath(domain.StreamLayoutSharded, "users", "a")
	write := func(id string, op domain.TxOp, timestamp int64, parent string, mode domain.HistoryMode) (chain.TxWrite, error) {
		tx := domain.Transaction{TxID: id, Timestamp: timestamp, Collection: "users", DocID: "a", Op: op, ParentHash: parent}
		if op == domain.TxOpPut {
			tx.Snapshot = []byte(`{"written":"` + id + `"}`)
		}
		w := buildTxWrite(t, stream, tx)
		w.HistoryMode, w.ExpectedStreamHead = mode, parent
		if mode == domain.HistoryModeAmend {
			w.Tx.ParentHash = ""
		}
		_, err := store.PutTx(ctx, w)
		return w, err
	}

	first, err := write("01FIRST", domain.TxOpPut, 1000, "", domain.HistoryModeAppend)
	if err != nil {
		t.Fatalf("the first put: %v", err)
	}
	main := syncTestMain(t, repo)
	second, err := write("01SECOND", domain.TxOpPut, 1000, first.TxHash, domain.HistoryModeAppend)
	if err != domain.ErrHeadChanged {
		t.Fatalf("a put stamped as the head of its stream is: %v; want domain.ErrHeadChanged itself", err)
	}
	if files := streamFiles(t, store, "a"); len(files) != 1 || !files[first.TxHash] || files[second.TxHash] ||
		charHead(t, store, "a") != first.TxHash || syncTestMain(t, repo) != main {
		t.Fatalf("after the put that was refused the stream holds %v, head %s, main %s; want the first transaction alone and main where it was",
			files, charHead(t, store, "a"), syncTestMain(t, repo))
	}

	// A file that is not the head: a delete takes the head, and a put
	// stamped as the first one would take the first one's file.
	tombstone, err := write("01DELETE", domain.TxOpDelete, 1001, first.TxHash, domain.HistoryModeAppend)
	if err != nil {
		t.Fatalf("the delete: %v", err)
	}
	if _, err := write("01THIRD", domain.TxOpPut, 1000, tombstone.TxHash, domain.HistoryModeAppend); err != domain.ErrHeadChanged {
		t.Fatalf("a put stamped as an older put of its stream is: %v; want domain.ErrHeadChanged itself", err)
	}
	later, err := write("01LATER", domain.TxOpPut, 1002, tombstone.TxHash, domain.HistoryModeAppend)
	if err != nil {
		t.Fatalf("a put stamped later than every transaction of its stream: %v", err)
	}
	if files := streamFiles(t, store, "a"); len(files) != 3 || !files[first.TxHash] || !files[tombstone.TxHash] || !files[later.TxHash] {
		t.Fatalf("the stream holds %v; want the three transactions that were acknowledged", files)
	}

	// The amend mode keeps one file, which every write replaces.
	amended := domain.StreamPath(domain.StreamLayoutSharded, "users", "b")
	for _, id := range []string{"01AMEND1", "01AMEND2"} {
		tx := domain.Transaction{TxID: id, Timestamp: 1000, Collection: "users", DocID: "b", Op: domain.TxOpPut, Snapshot: []byte(`{"written":"` + id + `"}`)}
		w := buildTxWrite(t, amended, tx)
		w.HistoryMode = domain.HistoryModeAmend
		if _, err := store.PutTx(ctx, w); err != nil {
			t.Fatalf("amend-mode put %s: %v", id, err)
		}
		if files := streamFiles(t, store, "b"); len(files) != 1 || !files[w.TxHash] {
			t.Fatalf("the amend-mode stream after %s holds %v; want that transaction alone", id, files)
		}
	}
}

// TestWritesWithAStoppedClockNeverShareATransactionFile writes one document
// through the real use cases, over the git store, with a clock that never
// moves: every operation, twice in a row where the use case allows it. In
// the append mode no transaction may take the file of another: a writer
// that holds the head of the stream (patch, delete, revert) stamps later
// than it, and so does a put, which reads only the hash of the head and is
// told the head's timestamp with it (the store reads it off the name of
// the head's file). Every write is acknowledged and is then in the log,
// chained to the one before. Each of the two patches used to be written to
// one file, and each put after the first to the file of the first; then the
// store refused such a put (domain.ErrHeadChanged), and its caller ran it
// again until the clock had moved.
//
// The amend mode keeps one file and no parent, so nothing can be replaced
// that should stay: every write succeeds and is stamped with the clock's
// time, as it always was.
func TestWritesWithAStoppedClockNeverShareATransactionFile(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	stopped := time.Unix(1_700_000_000, 0).UTC()
	services := func(t *testing.T, mode domain.HistoryMode) (*Store, *doc.PutService, *doc.PatchService, *doc.DeleteService, *doc.RevertService, *doc.LogService) {
		repo := t.TempDir()
		store := newTestRuntime(t).NewStore(repo, StoreOptions{Durability: domain.DurabilityRelaxed})
		if err := store.Init(ctx); err != nil {
			t.Fatal(err)
		}
		codecs := chain.Codecs{
			Canonicalizer: canonicaljson.Canonicalizer{}, Encoder: txv3.Encoder{}, Decoder: txv3.Decoder{}, Patcher: jsonpatch.Patcher{},
			Clock: fakes.Clock{At: stopped}, IDs: &fakes.SeqIDs{Format: "01STOPPED%017d"},
		}
		layout := domain.StreamLayoutSharded
		return store, doc.NewPutService(repo, doc.PutPorts{Write: store, Canonicalizer: codecs.Canonicalizer, Encoder: codecs.Encoder, Clock: codecs.Clock, IDs: codecs.IDs}, layout, mode, doc.Options{}),
			doc.NewPatchService(repo, doc.PatchPorts{Read: store, Write: store, Canonicalizer: codecs.Canonicalizer, Encoder: codecs.Encoder, Decoder: codecs.Decoder, Patcher: codecs.Patcher, Clock: codecs.Clock, IDs: codecs.IDs}, layout, mode, doc.Options{}),
			doc.NewDeleteService(repo, doc.DeletePorts{Read: store, Write: store, Decoder: codecs.Decoder, Encoder: codecs.Encoder, Clock: codecs.Clock, IDs: codecs.IDs}, layout, mode),
			doc.NewRevertService(repo, doc.RevertPorts{Read: store, Write: store, Canonicalizer: codecs.Canonicalizer, Encoder: codecs.Encoder, Decoder: codecs.Decoder, Patcher: codecs.Patcher, Clock: codecs.Clock, IDs: codecs.IDs}, layout, mode, doc.Options{}),
			doc.NewLogService(repo, doc.LogPorts{Read: store, Decoder: codecs.Decoder}, layout)
	}
	increment := []byte(`[{"op":"replace","path":"/n","value":2}]`)

	t.Run("append", func(t *testing.T) {
		t.Parallel()
		store, put, patch, del, revert, log := services(t, domain.HistoryModeAppend)
		var written []chain.PutResult
		ok := func(what string, result chain.PutResult, err error) chain.PutResult {
			t.Helper()
			if err != nil {
				t.Fatalf("%s: %v", what, err)
			}
			written = append(written, result)
			return result
		}
		first, err := put.Put(ctx, "users", "a", []byte(`{"n":1}`))
		ok("the first put", first, err)
		again, err := put.Put(ctx, "users", "a", []byte(`{"n":9}`))
		ok("a second put in the nanosecond of the first", again, err)
		for i := 0; i < 2; i++ {
			r, err := patch.Patch(ctx, "users", "a", increment)
			ok(fmt.Sprintf("patch %d", i+1), r, err)
		}
		tombstone, err := del.Delete(ctx, "users", "a")
		ok("the delete", tombstone, err)
		again, err = put.Put(ctx, "users", "a", []byte(`{"n":9}`))
		ok("a put after the delete, in the nanosecond of the first put", again, err)
		for i := 0; i < 2; i++ {
			r, err := revert.Revert(ctx, "users", "a", doc.RevertOptions{TxID: first.TxID})
			ok(fmt.Sprintf("revert %d to the first put", i+1), r, err)
		}
		r, err := del.Delete(ctx, "users", "a")
		ok("a second delete", r, err)
		r, err = revert.Revert(ctx, "users", "a", doc.RevertOptions{TxID: first.TxID})
		ok("a revert of the deleted document to its first put", r, err)
		r, err = revert.Revert(ctx, "users", "a", doc.RevertOptions{TxID: tombstone.TxID})
		ok("a revert to the first delete", r, err)

		entries, err := log.Log(ctx, "users", "a")
		if err != nil || len(entries) != len(written) {
			t.Fatalf("the log has %d entries (%v), want the %d writes that were acknowledged", len(entries), err, len(written))
		}
		for i, entry := range entries { // newest first
			want := written[len(written)-1-i]
			if entry.TxID != want.TxID || entry.TxHash != want.TxHash || entry.Timestamp != stopped.UnixNano()+int64(len(written)-1-i) {
				t.Fatalf("log entry %d = %+v; want the write %+v, stamped %d ns after the clock's time", i, entry, want, len(written)-1-i)
			}
			if i+1 < len(entries) && entry.ParentHash != entries[i+1].TxHash {
				t.Fatalf("log entry %d names the parent %s, want the transaction before it, %s", i, entry.ParentHash, entries[i+1].TxHash)
			}
		}
		if files := streamFiles(t, store, "a"); len(files) != len(written) {
			t.Fatalf("the stream holds %d files, want one for each of the %d writes that were acknowledged", len(files), len(written))
		}
	})

	t.Run("amend", func(t *testing.T) {
		t.Parallel()
		store, put, patch, del, revert, _ := services(t, domain.HistoryModeAmend)
		stream := domain.StreamPath(domain.StreamLayoutSharded, "users", "a")
		check := func(what string, result chain.PutResult, err error) {
			t.Helper()
			if err != nil {
				t.Fatalf("%s: %v", what, err)
			}
			blob, err := store.LoadHeadTx(ctx, stream)
			if err != nil {
				t.Fatalf("%s: the head of the stream: %v", what, err)
			}
			tx, err := txv3.Decoder{}.Decode(blob.Bytes)
			if err != nil || tx.TxID != result.TxID || tx.Timestamp != stopped.UnixNano() {
				t.Fatalf("%s wrote %+v (%v); want the transaction %s, stamped with the clock's time", what, tx, err, result.TxID)
			}
			if files := streamFiles(t, store, "a"); len(files) != 1 {
				t.Fatalf("%s left %d files in an amend-mode stream, want one", what, len(files))
			}
		}
		for i := 0; i < 2; i++ {
			r, err := put.Put(ctx, "users", "a", []byte(`{"n":1}`))
			check(fmt.Sprintf("put %d", i+1), r, err)
		}
		first, err := put.Put(ctx, "users", "a", []byte(`{"n":1}`))
		check("a third put", first, err)
		for i := 0; i < 2; i++ {
			r, err := patch.Patch(ctx, "users", "a", increment)
			check(fmt.Sprintf("patch %d", i+1), r, err)
		}
		patched, err := patch.Patch(ctx, "users", "a", increment)
		check("a third patch", patched, err)
		r, err := revert.Revert(ctx, "users", "a", doc.RevertOptions{TxID: patched.TxID})
		check("a revert to the head", r, err)
		r, err = del.Delete(ctx, "users", "a")
		check("the delete", r, err)
	})
}

// TestCommitOfATransactionIsDatedAsItsTransaction checks where the time of
// a commit comes from: the timestamp of its transaction, which the use case
// that wrote it read from its clock port, to the second and in UTC, for an
// unsigned commit and for one git signs. The adapter used to read the wall
// clock for it, a second clock nothing could set. A timestamp before the
// epoch, which git cannot write, dates the commit at the epoch.
func TestCommitOfATransactionIsDatedAsItsTransaction(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	stamped := time.Date(2001, time.September, 9, 1, 46, 40, 123_456_789, time.UTC)
	put := func(t *testing.T, store *Store, id string, timestamp int64) time.Time {
		t.Helper()
		tx := putTxDoc(id, timestamp)
		if _, err := store.PutTx(ctx, buildTxWrite(t, domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID), tx)); err != nil {
			t.Fatalf("PutTx %s: %v", id, err)
		}
		commit := charReadMain(t, store.repoPath).commit
		if _, offset := commit.Author.When.Zone(); offset != 0 || !commit.Author.When.Equal(commit.Committer.When) {
			t.Fatalf("commit times %v / %v, want one UTC time", commit.Author.When, commit.Committer.When)
		}
		return commit.Author.When
	}

	t.Run("unsigned", func(t *testing.T) {
		t.Parallel()
		store := newTestRuntime(t).NewStore(t.TempDir(), StoreOptions{Durability: domain.DurabilityRelaxed})
		if err := store.Init(ctx); err != nil {
			t.Fatal(err)
		}
		if when := put(t, store, "a", stamped.UnixNano()); !when.Equal(stamped.Truncate(time.Second)) {
			t.Fatalf("the commit is dated %v, want the second of its transaction, %v", when, stamped.Truncate(time.Second))
		}
		if when := put(t, store, "b", -5_000_000_000); !when.Equal(time.Unix(0, 0)) {
			t.Fatalf("the commit of a transaction stamped before the epoch is dated %v, want the epoch", when)
		}
	})

	t.Run("signed", func(t *testing.T) {
		t.Parallel()
		rt := requireGit(t)
		keygen, err := exec.LookPath("ssh-keygen")
		if err != nil {
			t.Skip("ssh-keygen not available for ssh commit signing")
		}
		key := filepath.Join(t.TempDir(), "signing")
		if out, err := exec.Command(keygen, "-q", "-t", "ed25519", "-N", "", "-f", key).CombinedOutput(); err != nil {
			t.Skipf("ssh-keygen failed: %v %s", err, out)
		}
		repo := t.TempDir()
		store := rt.NewStore(repo, StoreOptions{SignCommits: true, Durability: domain.DurabilityRelaxed})
		if err := store.Init(ctx); err != nil {
			t.Fatal(err)
		}
		// git config reads '\' as an escape: a Windows path goes in with '/'.
		for _, kv := range [][2]string{{"gpg.format", "ssh"}, {"user.signingkey", filepath.ToSlash(key)}} {
			if out, err := gitCommand(rt, "-C", repo, "config", kv[0], kv[1]).CombinedOutput(); err != nil {
				t.Fatalf("git config: %v %s", err, out)
			}
		}
		if when := put(t, store, "a", stamped.UnixNano()); !when.Equal(stamped.Truncate(time.Second)) || charReadMain(t, repo).commit.PGPSignature == "" {
			t.Fatalf("the signed commit is dated %v, want the second of its transaction, %v, and a signature", when, stamped.Truncate(time.Second))
		}
	})
}

// compactionReports makes rt record the failures of its compactions, and
// returns what it recorded so far.
func compactionReports(rt *Runtime) func() []error {
	var mu sync.Mutex
	var reports []error
	rt.options.CompactionFailed = func(_ string, err error) {
		mu.Lock()
		defer mu.Unlock()
		reports = append(reports, err)
	}
	return func() []error {
		mu.Lock()
		defer mu.Unlock()
		return append([]error(nil), reports...)
	}
}

// TestCompactionReportsARepositoryLockItCannotTake checks which failures of
// the repository lock a compaction keeps to itself. A lock that is held
// (maintenance runs) is none: the next write tries again. A lock that
// cannot be taken for any other reason is one, and the owner of the runtime
// is told: it used to be dropped with the first, so a repository whose lock
// file had become unusable stopped merging its packs without a word.
func TestCompactionReportsARepositoryLockItCannotTake(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rt := newTestRuntime(t)
	_, repo := compactionRepo(t, rt)
	reported := compactionReports(rt)
	// One pack more, stored without a write: a compaction is due, and none
	// has run.
	extra := []byte("the object of the pack that makes a compaction due\n")
	files, err := objstore.EncodePack([]objstore.PackObject{{Hash: plumbing.ComputeHash(plumbing.BlobObject, extra), Type: plumbing.BlobObject, Data: extra}}, rt.durability)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := objstore.WritePackFiles(repo, files, false, rt.durability); err != nil {
		t.Fatal(err)
	}
	due := len(gittest.PackFilesIn(t, repo, "pack-*.pack"))
	if due != objstore.CompactTriggerPacks {
		t.Fatalf("%d packs, want the %d a compaction starts at", due, objstore.CompactTriggerPacks)
	}

	// Maintenance holds the lock: not a failure, and nothing is merged.
	held, err := objstore.LockRepoExclusive(ctx, repo, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	rt.compact(ctx, repo, repo, false)
	if err := held.Unlock(); err != nil {
		t.Fatal(err)
	}
	if got := reported(); len(got) != 0 || len(gittest.PackFilesIn(t, repo, "pack-*.pack")) != due {
		t.Fatalf("a compaction that found the repository lock held reported %v and left %d packs", got, len(gittest.PackFilesIn(t, repo, "pack-*.pack")))
	}

	// The lock file is a directory: it cannot be opened for writing.
	lockFile := filepath.Join(repo, domain.RepoLockFile)
	if err := os.Remove(lockFile); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(lockFile, 0o755); err != nil {
		t.Fatal(err)
	}
	rt.compact(ctx, repo, repo, false)
	got := reported()
	if len(got) != 1 || !strings.HasPrefix(got[0].Error(), "open repository lock: ") || errors.Is(got[0], domain.ErrRepoBusy) {
		t.Fatalf("a compaction that could not open the repository lock reported %v; want the error of opening it, once", got)
	}
	if n := len(gittest.PackFilesIn(t, repo, "pack-*.pack")); n != due {
		t.Fatalf("%d packs after a compaction that took no lock, want the %d it found", n, due)
	}

	// With its lock back, the compaction merges.
	if err := os.Remove(lockFile); err != nil {
		t.Fatal(err)
	}
	rt.compact(ctx, repo, repo, false)
	if n := len(gittest.PackFilesIn(t, repo, "pack-*.pack")); n >= due || len(reported()) != 1 {
		t.Fatalf("%d packs and %v reported after the compaction that could take its lock", n, reported())
	}
}

// TestAPanicOfACompactionIsReportedNotRaised makes the merge of a
// compaction panic, inline in the write that made it due and on the
// goroutine of a background compaction. The write is committed either way
// and must return its result; the panic must end as a failure of the
// compaction, handed to the owner of the runtime, and the runtime must go
// on. It used to unwind through the write that had already been committed,
// and from the goroutine it ended the process.
func TestAPanicOfACompactionIsReportedNotRaised(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, background := range []bool{false, true} {
		t.Run(fmt.Sprintf("background=%v", background), func(t *testing.T) {
			t.Parallel()
			rt := newTestRuntime(t)
			_, repo := compactionRepo(t, rt)
			reported := compactionReports(rt)
			// A merge that syncs orders its finished pack before the
			// sources go, through the pack in place: the one barrier a
			// write never issues, and here it panics.
			working := rt.durability.Barrier
			rt.durability.Barrier = func(path string) error {
				if strings.HasSuffix(path, ".pack") {
					panic("the merge met something it was not written for")
				}
				return working(path)
			}
			rt.SetBackgroundCompaction(background)

			store := rt.NewStore(repo, StoreOptions{Durability: domain.DurabilityOrdered})
			tx := putTxDoc("due", 99)
			write := buildTxWrite(t, domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID), tx)
			result, err := store.PutTx(ctx, write)
			rt.WaitBackgroundCompaction()
			if err != nil || result.TxHash != write.TxHash || charHead(t, store, "due") != write.TxHash {
				t.Fatalf("the write whose compaction panicked = %+v, %v; want it committed and acknowledged", result, err)
			}
			got := reported()
			if len(got) != 1 || got[0].Error() != "compaction panicked: the merge met something it was not written for" {
				t.Fatalf("reported %v; want the panic of the compaction, once", got)
			}
			if left := gittest.StagedTempFiles(t, repo); len(left) != 0 {
				t.Fatalf("the merge that panicked left %v", left)
			}
			// The runtime goes on: the next write is acknowledged too.
			rt.durability.Barrier = working
			if next := charPut(t, store, "next", 100); charHead(t, store, "next") != next {
				t.Fatalf("head of the document written after the panic = %q, want %q", charHead(t, store, "next"), next)
			}
			rt.WaitBackgroundCompaction()
		})
	}
}

// TestARefThatMovedIsReportedAsMovedWhenItsFlushFails checks what the
// operations that move a ref outside a document write hand back when the
// ref moved and only the flush of the device that makes the move durable
// failed (domain.ErrDurabilityUnknown): the fast-forward of a fetch says
// that main moved, the integration of a sync names the commit main holds
// and the conflicts ref it made, and a truncate names the branches it made.
// Each used to answer as for a move that did not happen, with nothing
// beside the error, so their callers could not tell what the repository
// now held.
func TestARefThatMovedIsReportedAsMovedWhenItsFlushFails(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	flushFailed := errors.New("device flush failed")
	behind := func(t *testing.T) (rt *Runtime, store *Store, repo string, first, tip plumbing.Hash) {
		t.Helper()
		rt, store, repo, first, tip = repoBehindItsTip(t)
		rt.durability.FullDir = func(string) error { return flushFailed }
		return rt, store, repo, first, tip
	}
	unknown := func(t *testing.T, what string, err error) {
		t.Helper()
		if !errors.Is(err, domain.ErrDurabilityUnknown) || !errors.Is(err, flushFailed) {
			t.Fatalf("%s whose final flush failed: %v; want domain.ErrDurabilityUnknown wrapping the cause", what, err)
		}
	}

	t.Run("the fast-forward of a fetch", func(t *testing.T) {
		t.Parallel()
		rt, _, repo, _, tip := behind(t)
		moved, err := rt.fastForwardMain(ctx, repo, tip)
		unknown(t, "the fast-forward", err)
		if !moved || syncTestMain(t, repo) != tip {
			t.Fatalf("fastForwardMain = %v with main at %s; want true and main at %s", moved, syncTestMain(t, repo), tip)
		}
	})

	t.Run("the integration of a sync", func(t *testing.T) {
		t.Parallel()
		_, store, repo, first, tip := behind(t)
		err := store.Integrate(ctx, remoteapp.Fetched{Origin: true, Tip: tip.String()}, func(in remoteapp.Integration) error {
			saved, err := in.SaveLocal(ctx)
			unknown(t, "SaveLocal", err)
			if !strings.HasPrefix(err.Error(), "save conflicts ref: ") || !strings.HasPrefix(saved, conflictRefPrefix) || syncTestRef(t, repo, saved) != first {
				t.Errorf("SaveLocal = %q, %v; want the name of the ref it made, which holds local main %s", saved, err, first)
			}
			head, err := in.MoveMain(ctx)
			unknown(t, "MoveMain", err)
			if head != tip.String() {
				t.Errorf("MoveMain = %q; want the commit main was moved to, %s", head, tip)
			}
			return nil
		})
		if err != nil || syncTestMain(t, repo) != tip {
			t.Fatalf("Integrate: %v, main at %s; want main at %s", err, syncTestMain(t, repo), tip)
		}
	})

	t.Run("a truncate", func(t *testing.T) {
		t.Parallel()
		rt, store, repo, first, _ := behind(t)
		// The flush of the safety branch fails: the branch is there, and
		// the truncate ends with it.
		made, err := store.Truncate(ctx, charTruncatePlan(), "")
		unknown(t, "the safety branch of a truncate", err)
		if !strings.HasPrefix(err.Error(), "write backup ref: ") || made.NewBranch != "" || made.PlanCommit != "" || syncTestRef(t, repo, made.BackupBranch) != first {
			t.Fatalf("Truncate = %+v, %v; want the safety branch alone, at main %s", made, err, first)
		}
		// The flush of the plan branch fails: both branches are there.
		flushes := 0
		rt.durability.FullDir = func(string) error {
			if flushes++; flushes == 2 {
				return flushFailed
			}
			return nil
		}
		waitForNextSecond(t, made.BackupBranch)
		made, err = store.Truncate(ctx, charTruncatePlan(), "")
		unknown(t, "the plan branch of a truncate", err)
		if !strings.HasPrefix(err.Error(), "write truncated ref: ") || syncTestRef(t, repo, made.BackupBranch) != first || syncTestRef(t, repo, made.NewBranch).IsZero() {
			t.Fatalf("Truncate = %+v, %v; want both branches, which exist", made, err)
		}
		if rt.git.Look() == nil && (made.PlanCommit == "" || syncTestRef(t, repo, made.NewBranch).String() != made.PlanCommit) {
			t.Fatalf("Truncate = %+v; want the plan commit its branch names", made)
		}
	})
}

// repoBehindItsTip returns a repository of a runtime of its own, whose
// flush primitives only count, with the documents users/a and users/b, each
// written by one commit, and with main moved back to the first of the two:
// main is one commit behind tip, a commit the repository holds, which is
// what a fetch leaves before it fast-forwards.
func repoBehindItsTip(t *testing.T) (rt *Runtime, store *Store, repo string, first, tip plumbing.Hash) {
	t.Helper()
	rt = newTestRuntime(t)
	rt.durability = syncOps(&gittest.SyncCounter{})
	store, repo = charRepoWithDocs(t, rt, "a", "b")
	main := charReadMain(t, repo)
	first, tip = main.commit.ParentHashes[0], main.hash
	gitDir, err := filepath.EvalSymlinks(repo)
	if err != nil {
		t.Fatal(err)
	}
	if err := objstore.UpdateRef(gitDir, objstore.RefUpdate{Name: plumbing.ReferenceName(mainRefName), Expected: tip, Next: first, NoSync: true}, rt.durability); err != nil {
		t.Fatal(err)
	}
	return rt, store, repo, first, tip
}

// waitForNextSecond returns once the clock has left the second the branch
// named ledgerdb-backup-pretruncate-<UTC time> was made in: the branches of
// a truncate are named after the second of the call, and a second truncate
// within it is refused.
func waitForNextSecond(t *testing.T, branch string) {
	t.Helper()
	stamp := branch[strings.LastIndex(branch, "-")+1:]
	for time.Now().UTC().Format("20060102T150405Z") == stamp {
		time.Sleep(10 * time.Millisecond)
	}
}

// TestAWriteThatMergesAllocatesByThePacksItReads bounds what the write that
// makes a compaction due allocates, the merge of the packs included: a
// read buffer of 256 KiB for each of the 24 packs it merged, whatever their
// size, used to make it 6 MiB.
//
// It does not run in parallel: the count is the process's, and the tests
// that do run in parallel wait until it ended.
func TestAWriteThatMergesAllocatesByThePacksItReads(t *testing.T) {
	ctx := context.Background()
	rt := NewRuntime()
	defer rt.Close()
	repo := t.TempDir()
	store := rt.NewStore(repo, StoreOptions{Durability: domain.DurabilityRelaxed})
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	for n := 0; n < objstore.CompactTriggerPacks-1; n++ {
		if _, err := store.PutTx(ctx, compactionBenchWrite(t, n)); err != nil {
			t.Fatal(err)
		}
	}
	last := compactionBenchWrite(t, objstore.CompactTriggerPacks-1)

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	_, err := store.PutTx(ctx, last)
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(gittest.PackFilesIn(t, repo, "pack-*.pack")); n != 1 {
		t.Fatalf("%d packs after the write that made a compaction due, want the one merged pack", n)
	}
	const limit = 2 << 20
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > limit {
		t.Fatalf("the write that merged %d packs allocated %d bytes, want at most %d", objstore.CompactTriggerPacks, allocated, limit)
	}
}

// TestASyncResolutionNeverReplacesATransactionFile gives the integration of
// a sync a resolution whose transaction has the timestamp and the operation
// of one the stream already holds on the tip. A resolution is written with
// the files of a document write (writeTxBlobs), so it gets the same
// refusal: the integration fails as a write on a stream that moved, and
// nothing is written over the transaction that was there. The use case
// stamps a resolution later than both heads, which keeps it off their
// files; this is what holds for a file that is not a head.
func TestASyncResolutionNeverReplacesATransactionFile(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, store, repo, first, tip := repoBehindItsTip(t)
	// On the tip, users/b holds the put the second commit made; a
	// resolution stamped as that put would take its file.
	tx := domain.Transaction{TxID: "01RESOLUTION", Timestamp: charTxNanos(2), Collection: "users", DocID: "b", Op: domain.TxOpPut,
		Snapshot: []byte(`{"id":"resolved"}`)}
	write := buildTxWrite(t, domain.StreamPath(domain.StreamLayoutSharded, "users", "b"), tx)
	write.HistoryMode = domain.HistoryModeAppend
	write.StatePath, write.StateTxBytes = domain.StatePath(domain.StreamLayoutSharded, "users", "b"), write.TxBytes

	var resolved, later error
	err := store.Integrate(ctx, remoteapp.Fetched{Origin: true, Tip: tip.String()}, func(in remoteapp.Integration) error {
		resolved = in.WriteTx(ctx, write)
		// Stamped one nanosecond later, the same resolution has a file of
		// its own.
		tx.Timestamp++
		after := buildTxWrite(t, write.StreamPath, tx)
		after.HistoryMode, after.StatePath, after.StateTxBytes = write.HistoryMode, write.StatePath, after.TxBytes
		later = in.WriteTx(ctx, after)
		return nil
	})
	if err != nil || resolved != domain.ErrHeadChanged || later != nil {
		t.Fatalf("Integrate: %v; a resolution stamped as a transaction of its stream: %v, and one stamped later: %v; want domain.ErrHeadChanged itself for the first alone", err, resolved, later)
	}
	if syncTestMain(t, repo) != first {
		t.Fatalf("main moved to %s without MoveMain", syncTestMain(t, repo))
	}
}

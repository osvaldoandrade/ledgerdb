package gitrepo

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"testing"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// charDocDir is the directory of document users/u1 inside its collection:
// "DOC_" and the SHA-256 of "users/u1" in hex. The sharded layout puts it
// below the first two bytes of that hash, bf/fe/.
const charDocDir = "DOC_bffe964c6e7645a5d25261ce1f5215e691e19d592abf0db1193d93f7fc7b75db"

// charInitListing returns what Init leaves in a new repository directory,
// as charListing lists it. Each call returns a new slice, so a test may
// extend or sort it.
func charInitListing() []string {
	return []string{
		"HEAD",
		"config",
		"objects/",
		"objects/info/",
		"objects/pack/",
		"refs/",
		"refs/heads/",
		"refs/tags/",
	}
}

// charWrittenListing returns the repository directory once it has been
// written to, whatever the number of writes: the lock file, the reflog of
// main and main itself joined what Init created. Objects are in objects/pack
// only (no objects/<xx>/ directory of loose objects), there is no packed-refs
// and no other ref. Each call returns a new slice, as for charInitListing.
func charWrittenListing() []string {
	return []string{
		"HEAD",
		"config",
		"ledgerdb.lock",
		"logs/",
		"logs/refs/",
		"logs/refs/heads/",
		"logs/refs/heads/main",
		"objects/",
		"objects/info/",
		"objects/pack/",
		"refs/",
		"refs/heads/",
		"refs/heads/main",
		"refs/tags/",
	}
}

// charWriteStep is one use case run on document users/u1, and what the
// repository must hold afterwards.
type charWriteStep struct {
	// op is put, patch, snapshot or delete.
	op string
	// headTx is the file of tx/ that the stream HEAD names after the step.
	headTx string
	// txFiles are all the files of the stream's tx/ after the step.
	txFiles []string
	// headOp is the operation of the transaction stored in headTx.
	headOp domain.TxOp
	// stateIsHeadTx tells whether state/.../tx/current.txpb is the very blob
	// of headTx.
	stateIsHeadTx bool
	// tree is the root tree of main after the step.
	tree string
	// packObjects is the number of objects in the pack the step wrote; 0
	// means the step must write nothing at all.
	packObjects int
}

// charWriteCase is the same four steps in one stream layout and history
// mode. shard is what the layout puts between the collection and the
// document directory.
type charWriteCase struct {
	layout domain.StreamLayout
	mode   domain.HistoryMode
	shard  string
	steps  []charWriteStep
}

// The names of append mode are "<unix nanoseconds of the tx>_<op>.txpb".
const (
	charPutTx    = "1700000000000001000_put.txpb"
	charPatchTx  = "1700000000000002000_patch.txpb"
	charMergeTx  = "1700000000000003000_merge.txpb"
	charDeleteTx = "1700000000000004000_delete.txpb"
	// charCurrentTx is the only tx file of an amend-mode stream, and of
	// every state entry.
	charCurrentTx = "current.txpb"
)

// charAppendSteps returns the four steps (put, patch, snapshot, delete) of
// document users/u1 in append history mode, where each step adds a tx file of
// its own named after its transaction; trees and packObjects are the root
// tree id and the pack size each step must leave.
func charAppendSteps(trees [4]string, packObjects [4]int) []charWriteStep {
	return []charWriteStep{
		{op: "put", headTx: charPutTx, txFiles: []string{charPutTx},
			headOp: domain.TxOpPut, stateIsHeadTx: true, tree: trees[0], packObjects: packObjects[0]},
		// The stream gets the patch; the state gets a merge snapshot of the
		// patched document, another blob.
		{op: "patch", headTx: charPatchTx, txFiles: []string{charPutTx, charPatchTx},
			headOp: domain.TxOpPatch, stateIsHeadTx: false, tree: trees[1], packObjects: packObjects[1]},
		// A snapshot writes a merge transaction to the stream only: the state
		// entry stays the blob the patch wrote.
		{op: "snapshot", headTx: charMergeTx, txFiles: []string{charPutTx, charPatchTx, charMergeTx},
			headOp: domain.TxOpMerge, stateIsHeadTx: false, tree: trees[2], packObjects: packObjects[2]},
		{op: "delete", headTx: charDeleteTx, txFiles: []string{charPutTx, charPatchTx, charMergeTx, charDeleteTx},
			headOp: domain.TxOpDelete, stateIsHeadTx: true, tree: trees[3], packObjects: packObjects[3]},
	}
}

// charAmendSteps returns the same four steps in amend history mode, where
// the stream only ever holds current.txpb. The snapshot writes nothing, so it
// takes three trees (put, patch, delete) and one pack size for the three
// steps that write.
func charAmendSteps(trees [3]string, packObjects int) []charWriteStep {
	current := []string{charCurrentTx}
	return []charWriteStep{
		{op: "put", headTx: charCurrentTx, txFiles: current,
			headOp: domain.TxOpPut, stateIsHeadTx: true, tree: trees[0], packObjects: packObjects},
		// In amend mode a patch is stored as a merge transaction (the whole
		// patched document), and the state entry is that same blob.
		{op: "patch", headTx: charCurrentTx, txFiles: current,
			headOp: domain.TxOpMerge, stateIsHeadTx: true, tree: trees[1], packObjects: packObjects},
		// A stream of one transaction is never snapshotted: nothing is
		// written.
		{op: "snapshot", headTx: charCurrentTx, txFiles: current,
			headOp: domain.TxOpMerge, stateIsHeadTx: true, tree: trees[1], packObjects: 0},
		{op: "delete", headTx: charCurrentTx, txFiles: current,
			headOp: domain.TxOpDelete, stateIsHeadTx: true, tree: trees[2], packObjects: packObjects},
	}
}

// run executes one step on document users/u1, which writes the n-th
// transaction of the repository if it writes one. It returns what the use
// case reported (the zero value for a snapshot, which reports no
// transaction). An unknown op, an error, or issues reported by the snapshot
// fail the test.
//
// Time: O(u) | Space: O(u), where u is the cost of the use case: one write
// through the store, or for a snapshot a pass over every stream.
func (w *charWriter) run(t *testing.T, op string, n int) chain.PutResult {
	t.Helper()
	w.at(n)
	var result chain.PutResult
	var err error
	switch op {
	case "put":
		result, err = w.put.Put(w.ctx, "users", "u1", []byte(`{"name":"Ada","n":1}`))
	case "patch":
		result, err = w.patch.Patch(w.ctx, "users", "u1", []byte(`[{"op":"replace","path":"/n","value":2}]`))
	case "delete":
		result, err = w.delete.Delete(w.ctx, "users", "u1")
	case "snapshot":
		var snapshot maintenanceapp.SnapshotResult
		snapshot, err = w.snapshot.Snapshot(w.ctx, maintenanceapp.SnapshotOptions{Threshold: 1})
		if err == nil && len(snapshot.Issues) > 0 {
			err = fmt.Errorf("snapshot issues: %+v", snapshot.Issues)
		}
	default:
		t.Fatalf("unknown step %q", op)
	}
	if err != nil {
		t.Fatalf("%s: %v", op, err)
	}
	return result
}

// TestCharacterizationWriteLeavesExactRepository pins everything one write
// leaves in the repository, for a put, a patch, a snapshot (a merge
// transaction) and a delete of one document, in both stream layouts and both
// history modes:
//
//   - the commit tree: its two roots, the exact set of paths below documents/
//     and state/, the names of the transaction files, the content of the
//     stream and state HEAD files, which state blob is the stream blob, and
//     the root tree id, which covers every path, mode and byte of the tree;
//   - the commit: message, author and committer other than their time, and
//     parents (a commit of amend mode has none);
//   - the files of the repository directory: the refs, the lock file, the
//     reflog of main and its line format;
//   - the objects: one new pack per write, named after its checksum, with its
//     index, holding exactly the objects of the write, and nothing loose;
//   - what the use case and the store report and read back.
//
// A refactor of the write path (tree edits, pack writing, ref update, commit
// encoding) breaks it by storing objects elsewhere (loose, or twice), by
// reordering or renaming tree entries, by changing a message or an identity,
// or by leaving another file behind. If only the root tree id differs while
// the paths match, the bytes of a blob changed: a transaction encoding or a
// HEAD file.
func TestCharacterizationWriteLeavesExactRepository(t *testing.T) {
	t.Parallel()
	cases := []charWriteCase{
		{
			layout: domain.StreamLayoutFlat, mode: domain.HistoryModeAppend, shard: "",
			steps: charAppendSteps([4]string{
				"0c3d9e0e669b62395178cc5a91ad6877c9b0b3aa",
				"bd388304ef1daadca40cf1ca75c57bd1a8faafec",
				"c401d307bbe01737458ea96723b2c557ea6ae2a3",
				"02edd4c7d9266382bc756099b9ebc1dc4fbb85b3",
			}, [4]int{13, 14, 8, 13}),
		},
		{
			layout: domain.StreamLayoutSharded, mode: domain.HistoryModeAppend, shard: "bf/fe/",
			steps: charAppendSteps([4]string{
				"ddb296105d7f5662d62af2aa7cf796092786ad0e",
				"06f6d749c33294b145f1cc0b591c6b2a9856fc6e",
				"f83f1101854792430b9897968bdbac648261baa8",
				"36799eb635c26722d4a0147b70e374482eaf6695",
			}, [4]int{17, 18, 10, 17}),
		},
		{
			layout: domain.StreamLayoutFlat, mode: domain.HistoryModeAmend, shard: "",
			steps: charAmendSteps([3]string{
				"6a28719a4855d2e9a7d933ddab0bfd3ea88db588",
				"f63acb8b08b09037e4cd33001e0d4171157b8c7b",
				"6b90641f5f87fd3fec1bc7945f834c220719dfd7",
			}, 8),
		},
		{
			layout: domain.StreamLayoutSharded, mode: domain.HistoryModeAmend, shard: "bf/fe/",
			steps: charAmendSteps([3]string{
				"4d023bbd6eedcef72216e15c42b686a75ebdeae3",
				"1d3144d313915b441733653b3d4f330fc872f1c3",
				"b843c2f45c8a0fe58b6005699c53cf3d1176a3c6",
			}, 10),
		},
	}
	for _, tc := range cases {
		t.Run(string(tc.layout)+"_"+string(tc.mode), func(t *testing.T) {
			t.Parallel()
			started := time.Now()
			// The default durability: what a store writes unless told otherwise.
			w := newCharWriter(t, testRuntime, tc.layout, tc.mode, "")
			run := &charWriteRun{
				mode:    tc.mode,
				w:       w,
				started: started,
				stream:  "documents/users/" + tc.shard + charDocDir,
				state:   "state/users/" + tc.shard + charDocDir,
				tip:     charZeroHash,
				packs:   map[string]int{},
			}
			gittest.EqualStrings(t, "repository directory after Init", charListing(t, w.repo), charInitListing())
			if packs := charPacks(t, w.repo); len(packs) != 0 {
				t.Fatalf("Init wrote packs: %v", packs)
			}

			for _, step := range tc.steps {
				result := w.run(t, step.op, run.txs+1)
				if step.packObjects == 0 {
					run.checkNothingWritten(t, step)
					continue
				}
				run.txs++
				main := run.checkObjectsAndFiles(t, step)
				txHash := run.checkTree(t, step, main)
				run.checkCommit(t, step, main)
				run.checkRefs(t, step, main)
				run.tip = main.hash.String()
				if step.op != "snapshot" {
					want := chain.PutResult{CommitHash: run.tip, TxHash: txHash, TxID: charTxID(run.txs)}
					if result != want {
						t.Fatalf("%s: result %+v, want %+v", step.op, result, want)
					}
				}
				run.checkReadBack(t, step, main, txHash)
			}

			// Without db.yaml the format is read back from that tree.
			format, err := testRuntime.DetectStreamFormat(w.ctx, w.repo)
			wantFormat := StreamFormat{Layout: tc.layout, HistoryMode: tc.mode, Found: true, Ref: "refs/heads/main", Collections: 1}
			if err != nil || format != wantFormat {
				t.Fatalf("DetectStreamFormat = %+v, %v; want %+v", format, err, wantFormat)
			}
			manifest, source, err := testRuntime.ResolveManifest(w.ctx, w.repo, w.repo)
			if err != nil || source != ManifestSourceDetected || manifest.Version != 2 || manifest.Name != filepath.Base(w.repo) ||
				manifest.StreamLayout != tc.layout || manifest.HistoryMode != tc.mode ||
				!manifest.CreatedAt.IsZero() || manifest.AppliedMigrations != nil {
				t.Fatalf("ResolveManifest = %+v from %q, %v", manifest, source, err)
			}
		})
	}
}

// charWriteRun follows one charWriteCase while its steps run. Its check
// methods fail the test on the first difference; their costs name B and b as
// charPacks does, T as charReadMain does, and l for the size of the reflog
// of main.
type charWriteRun struct {
	mode    domain.HistoryMode
	w       *charWriter
	started time.Time
	// stream and state are the tree paths of document users/u1.
	stream, state string
	// tip is main before the current step (charZeroHash: no main yet), moves
	// the reflog main must have, packs the packs of the repository and txs
	// the number of transactions written, all three before the current step
	// until its checks bring them up to date.
	tip   string
	moves []charRefMove
	packs map[string]int
	txs   int
}

// checkNothingWritten checks that the step left main, its reflog and the
// packs alone.
//
// Time: O(B + T + l) | Space: O(b + T + l).
func (r *charWriteRun) checkNothingWritten(t *testing.T, step charWriteStep) {
	t.Helper()
	if packs := charPacks(t, r.w.repo); len(packs) != len(r.packs) {
		t.Fatalf("%s: wrote a pack (%d packs, had %d)", step.op, len(packs), len(r.packs))
	}
	if got := charReadMain(t, r.w.repo).hash.String(); got != r.tip {
		t.Fatalf("%s: moved main from %s to %s", step.op, r.tip, got)
	}
	if got := charReflog(t, r.w.repo, "refs/heads/main", r.started); len(got) != len(r.moves) {
		t.Fatalf("%s: reflog of main has %d lines, want %d", step.op, len(got), len(r.moves))
	}
}

// checkObjectsAndFiles checks that the step added one pack holding exactly
// its objects, and that the repository directory holds the files of
// charWrittenListing only (so nothing loose). It records the packs and
// returns main as read from disk.
//
// Time: O(B + T + e·log e) | Space: O(b + T + e), where e is the number of
// entries of the repository directory.
func (r *charWriteRun) checkObjectsAndFiles(t *testing.T, step charWriteStep) charMain {
	t.Helper()
	packs := charPacks(t, r.w.repo)
	if name, objects := charNewPack(t, r.packs, packs); objects != step.packObjects {
		t.Fatalf("%s: %s holds %d objects, want %d", step.op, name, objects, step.packObjects)
	}
	r.packs = packs
	gittest.EqualStrings(t, "repository directory after "+step.op, charListing(t, r.w.repo), charWrittenListing())
	if got := charReadFile(t, r.w.repo, "ledgerdb.lock"); got != "" {
		t.Fatalf("%s: ledgerdb.lock holds %q, want an empty file", step.op, got)
	}
	return charReadMain(t, r.w.repo)
}

// txPaths returns the tree paths of the stream's transaction files after
// step.
//
// Time: O(n) | Space: O(n), where n is len(step.txFiles).
func (r *charWriteRun) txPaths(step charWriteStep) []string {
	paths := make([]string, 0, len(step.txFiles))
	for _, name := range step.txFiles {
		paths = append(paths, r.stream+"/tx/"+name)
	}
	return paths
}

// checkTree checks the tree of main after step: its roots, its paths, the
// HEAD files, whether the state blob is the stream blob, the root tree id
// and the transaction the stream HEAD names. It returns the hash of that
// transaction (the SHA-256 of its bytes).
//
// Time: O(f + x) | Space: O(f + x), where f is the number of files in the
// tree and x the size of the transaction.
func (r *charWriteRun) checkTree(t *testing.T, step charWriteStep, main charMain) string {
	t.Helper()
	headPath, statePath := r.stream+"/tx/"+step.headTx, r.state+"/tx/"+charCurrentTx
	gittest.EqualStrings(t, "root tree after "+step.op, main.roots, []string{"0040000 documents", "0040000 state"})
	wantPaths := append([]string{r.stream + "/HEAD"}, r.txPaths(step)...)
	wantPaths = append(wantPaths, r.state+"/HEAD", statePath)
	gittest.EqualStrings(t, "tree paths after "+step.op, main.paths, wantPaths)
	if got, want := main.contents[r.stream+"/HEAD"], "tx/"+step.headTx+"\n"; got != want {
		t.Fatalf("%s: stream HEAD holds %q, want %q", step.op, got, want)
	}
	if got, want := main.contents[r.state+"/HEAD"], "tx/"+charCurrentTx+"\n"; got != want {
		t.Fatalf("%s: state HEAD holds %q, want %q", step.op, got, want)
	}
	if same := main.blobs[headPath] == main.blobs[statePath]; same != step.stateIsHeadTx {
		t.Fatalf("%s: state blob %s, stream blob %s: same=%v, want %v", step.op,
			main.blobs[statePath], main.blobs[headPath], same, step.stateIsHeadTx)
	}
	if got := main.commit.TreeHash.String(); got != step.tree {
		t.Fatalf("%s: root tree is %s, want %s", step.op, got, step.tree)
	}

	headBytes := []byte(main.contents[headPath])
	tx, err := txv3.Decoder{}.Decode(headBytes)
	if err != nil {
		t.Fatalf("%s: decode %s: %v", step.op, step.headTx, err)
	}
	if tx.TxID != charTxID(r.txs) || tx.Op != step.headOp || tx.Timestamp != charTxNanos(r.txs) {
		t.Fatalf("%s: %s holds tx %s op %s at %d, want %s op %s at %d", step.op, step.headTx,
			tx.TxID, tx.Op, tx.Timestamp, charTxID(r.txs), step.headOp, charTxNanos(r.txs))
	}
	sum := sha256.Sum256(headBytes)
	return hex.EncodeToString(sum[:])
}

// checkCommit checks the message, the identities and the parents of the
// commit of the step: the previous main in append mode (none for the first
// commit), none in amend mode.
//
// Time: O(p) | Space: O(p), where p is the number of parents of the commit.
func (r *charWriteRun) checkCommit(t *testing.T, step charWriteStep, main charMain) {
	t.Helper()
	commit := main.commit
	if want := "ledgerdb tx " + charTxID(r.txs); commit.Message != want {
		t.Fatalf("%s: commit message %q, want %q", step.op, commit.Message, want)
	}
	for role, who := range map[string]object.Signature{"author": commit.Author, "committer": commit.Committer} {
		_, offset := who.When.Zone()
		if who.Name != "ledgerdb" || who.Email != "ledgerdb@local" || offset != 0 {
			t.Fatalf("%s: %s is %s <%s> at UTC%+d s, want ledgerdb <ledgerdb@local> in UTC", step.op, role, who.Name, who.Email, offset)
		}
	}
	if !commit.Author.When.Equal(commit.Committer.When) {
		t.Fatalf("%s: author time %v differs from committer time %v", step.op, commit.Author.When, commit.Committer.When)
	}
	var want, parents []string
	if r.mode == domain.HistoryModeAppend && r.tip != charZeroHash {
		want = []string{r.tip}
	}
	for _, parent := range commit.ParentHashes {
		parents = append(parents, parent.String())
	}
	gittest.EqualStrings(t, "parents of the commit of "+step.op, parents, want)
}

// checkRefs checks that HEAD and main are the only refs and that the reflog
// of main gained one line, which it records. The reflog links every value of
// main, also in amend mode, where the commits themselves have no parent.
//
// Time: O(n·log n + l) | Space: O(n + l), where n is the number of refs.
func (r *charWriteRun) checkRefs(t *testing.T, step charWriteStep, main charMain) {
	t.Helper()
	tip := main.hash.String()
	gittest.EqualStrings(t, "refs after "+step.op, charRefs(t, r.w.repo), []string{"HEAD -> refs/heads/main", "refs/heads/main " + tip})
	if got := charReadFile(t, r.w.repo, "refs/heads/main"); got != tip+"\n" {
		t.Fatalf("%s: refs/heads/main holds %q, want %q", step.op, got, tip+"\n")
	}
	if got := charReadFile(t, r.w.repo, "HEAD"); got != "ref: refs/heads/main\n" {
		t.Fatalf("%s: HEAD holds %q", step.op, got)
	}
	r.moves = append(r.moves, charRefMove{from: r.tip, to: tip, message: "ledgerdb tx " + charTxID(r.txs)})
	if got := charReflog(t, r.w.repo, "refs/heads/main", r.started); fmt.Sprint(got) != fmt.Sprint(r.moves) {
		t.Fatalf("%s: reflog of main:\n got %v\nwant %v", step.op, got, r.moves)
	}
}

// checkReadBack checks that the store reads back the paths and bytes the
// tree holds: the stream head, the head transactions of stream and state,
// and every transaction of the stream.
//
// Time: O(R + X) | Space: O(X), where R is the cost of the store's lookups
// (four reads through its cached handle) and X the total size of the
// stream's transactions, which LoadStreamTxs reads.
func (r *charWriteRun) checkReadBack(t *testing.T, step charWriteStep, main charMain, txHash string) {
	t.Helper()
	w := r.w
	headPath, statePath := r.stream+"/tx/"+step.headTx, r.state+"/tx/"+charCurrentTx
	if got, _, err := w.store.LoadStreamHead(w.ctx, r.stream); err != nil || got != txHash {
		t.Fatalf("%s: LoadStreamHead = %q, %v; want %q", step.op, got, err, txHash)
	}
	for _, read := range []struct{ dir, path string }{{r.stream, headPath}, {r.state, statePath}} {
		blob, err := w.store.LoadHeadTx(w.ctx, read.dir)
		if err != nil || blob.Path != read.path || string(blob.Bytes) != main.contents[read.path] {
			t.Fatalf("%s: LoadHeadTx(%s) = %q (%d bytes), %v; want %q", step.op, read.dir, blob.Path, len(blob.Bytes), err, read.path)
		}
	}
	blobs, err := w.store.LoadStreamTxs(w.ctx, r.stream)
	if err != nil {
		t.Fatalf("%s: LoadStreamTxs: %v", step.op, err)
	}
	var loaded []string
	for _, blob := range blobs {
		loaded = append(loaded, blob.Path)
		if string(blob.Bytes) != main.contents[blob.Path] {
			t.Fatalf("%s: LoadStreamTxs returned other bytes than the tree holds for %s", step.op, blob.Path)
		}
	}
	gittest.EqualStrings(t, "LoadStreamTxs after "+step.op, loaded, r.txPaths(step))
}

// TestCharacterizationTwentyFourthWriteCompactsPacks pins when and how the
// packs of single writes are merged. Each of the first 23 writes of a new
// repository leaves a pack of its own and nothing else. The 24th merges all
// 24 into one pack, named after its checksum like any other, that holds every
// object exactly once (objects that several writes stored, such as the state
// HEAD blob, are kept once), and leaves ledgerdb-compact.lock behind. Nothing
// is lost: every document reads as before.
//
// By default the merge runs inside the write that triggers it. With
// SetBackgroundCompaction, a switch of the runtime that also applies to the
// stores made from it before it was turned on, the write returns first and
// WaitBackgroundCompaction waits for the same result.
//
// The threshold and the merge are constants and code of the write path, and
// the switch and the registry of running compactions belong to the runtime,
// one per process: a refactor that moves them must keep the trigger, the
// result, and the fact that one switch governs every store of the runtime.
func TestCharacterizationTwentyFourthWriteCompactsPacks(t *testing.T) {
	for _, background := range []bool{false, true} {
		name := "inline"
		if background {
			name = "background"
		}
		t.Run(name, func(t *testing.T) {
			const trigger = 24
			w := newCharWriter(t, testRuntime, domain.StreamLayoutSharded, domain.HistoryModeAppend, domain.DurabilityRelaxed)
			if background {
				testRuntime.SetBackgroundCompaction(true)
				t.Cleanup(func() {
					testRuntime.WaitBackgroundCompaction()
					testRuntime.SetBackgroundCompaction(false)
				})
			}
			heads := make(map[string]string, trigger)
			put := func(n int) {
				t.Helper()
				id := fmt.Sprintf("d%02d", n)
				w.at(n)
				result, err := w.put.Put(w.ctx, "users", id, []byte(fmt.Sprintf(`{"n":%d}`, n)))
				if err != nil {
					t.Fatalf("put %s: %v", id, err)
				}
				heads[id] = result.TxHash
				// Nothing to wait for unless compaction runs in the
				// background; then no merge may still be running when the
				// next write, or the test, looks at the packs.
				testRuntime.WaitBackgroundCompaction()
			}
			for n := 1; n < trigger; n++ {
				put(n)
				if packs := charPacks(t, w.repo); len(packs) != n {
					t.Fatalf("%d packs after %d writes, want one per write", len(packs), n)
				}
			}
			gittest.EqualStrings(t, "repository directory before the 24th write", charListing(t, w.repo), charWrittenListing())

			// The pack of the 24th write exists from the moment its objects
			// are published until the merge: list all 24 then.
			var before map[string]bool
			var total int
			testRuntime.hooks.beforeRefUpdate = func() {
				packs := charPacks(t, w.repo)
				if len(packs) != trigger {
					t.Errorf("%d packs while the 24th write publishes, want %d", len(packs), trigger)
				}
				for _, objects := range packs {
					total += objects
				}
				before = charPackedObjectIDs(t, w.repo)
			}
			t.Cleanup(func() { testRuntime.hooks.beforeRefUpdate = nil })
			put(trigger)
			testRuntime.hooks.beforeRefUpdate = nil

			if runtime.GOOS == "windows" {
				// A pack file or an index another program has open cannot be
				// deleted there; it stays until a later merge or maintenance
				// run. Only the merge itself is certain.
				left, err := filepath.Glob(filepath.Join(w.repo, "objects", "pack", "pack-*.pack"))
				if err != nil || len(left) >= trigger {
					t.Fatalf("%d packs after the 24th write (%v): nothing was merged", len(left), err)
				}
				return
			}
			packs := charPacks(t, w.repo)
			if len(packs) != 1 {
				t.Fatalf("%d packs after the 24th write, want the single merged pack", len(packs))
			}
			after := charPackedObjectIDs(t, w.repo)
			if len(before) == 0 || len(after) != len(before) || len(before) >= total {
				t.Fatalf("the merged pack holds %d objects; the 24 packs held %d entries for %d distinct objects", len(after), total, len(before))
			}
			for id := range before {
				if !after[id] {
					t.Fatalf("object %s is missing from the merged pack", id)
				}
			}
			want := append(charWrittenListing(), "ledgerdb-compact.lock")
			sort.Strings(want)
			gittest.EqualStrings(t, "repository directory after the 24th write", charListing(t, w.repo), want)
			if got := charReadFile(t, w.repo, "ledgerdb-compact.lock"); got != "" {
				t.Fatalf("ledgerdb-compact.lock holds %q, want an empty file", got)
			}
			for id, want := range heads {
				if got := charHead(t, w.store, id); got != want {
					t.Fatalf("head of %s after the merge = %q, want %q", id, got, want)
				}
			}
			if main := charReadMain(t, w.repo); len(main.paths) != 4*trigger {
				t.Fatalf("the tree of main has %d files after the merge, want %d", len(main.paths), 4*trigger)
			}
			// The next write starts a new pack next to the merged one.
			put(trigger + 1)
			if packs := charPacks(t, w.repo); len(packs) != 2 {
				t.Fatalf("%d packs after the 25th write, want the merged pack and one more", len(packs))
			}
		})
	}
}

// TestCharacterizationInitWritesExactFiles pins the two files Init writes,
// byte for byte, and what Init does to a path it cannot use: an existing
// repository is refused with git.ErrRepositoryAlreadyExists (restoring a
// bundle into an existing repository tests for it) and a message that says
// "repository already exists" twice (the wrapper repeats the text of the
// error it wraps; pinned as it is), missing parent directories are created,
// and a cancelled context creates nothing.
//
// git, go-git and other tools read HEAD and config: a refactor of Init breaks
// this by setting the options in another order, by dropping one, or by
// leaving HEAD at go-git's default refs/heads/master.
func TestCharacterizationInitWritesExactFiles(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repo := filepath.Join(t.TempDir(), "not", "yet", "there")
	store := NewStore(repo)
	if err := store.Init(ctx); err != nil {
		t.Fatalf("Init below missing directories: %v", err)
	}
	gittest.EqualStrings(t, "repository directory after Init", charListing(t, repo), charInitListing())
	if got := charReadFile(t, repo, "HEAD"); got != "ref: refs/heads/main\n" {
		t.Fatalf("HEAD holds %q", got)
	}
	const wantConfig = "[core]\n\tbare = true\n\tlogAllRefUpdates = true\n[gc]\n\tauto = 0\n[receive]\n\tautogc = false\n"
	if got := charReadFile(t, repo, "config"); got != wantConfig {
		t.Fatalf("config holds %q, want %q", got, wantConfig)
	}

	err := store.Init(ctx)
	if err == nil || err.Error() != "repository already exists: repository already exists" {
		t.Fatalf("Init of an existing repository: %v", err)
	}
	if !errors.Is(err, git.ErrRepositoryAlreadyExists) {
		t.Fatalf("Init of an existing repository must wrap git.ErrRepositoryAlreadyExists, got %v", err)
	}
	gittest.EqualStrings(t, "repository directory after a refused Init", charListing(t, repo), charInitListing())

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	untouched := filepath.Join(t.TempDir(), "untouched")
	if err := NewStore(untouched).Init(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatalf("Init with a cancelled context: %v", err)
	}
	if entries := charListing(t, filepath.Dir(untouched)); len(entries) != 0 {
		t.Fatalf("Init with a cancelled context created %v", entries)
	}
}

// TestCharacterizationPutTxStoresWhatItIsGiven pins that PutTx is a plain
// pipe to the tree: it validates neither the transaction nor that the bytes
// encode it, and derives every name from the fields it is given.
//
//   - The stream path may be written with backslashes and a leading "./"; the
//     tree always gets slashes.
//   - The tx file is "<Timestamp>_<op>.txpb", with "unknown" for an operation
//     that is none of put, patch, delete, merge.
//   - Without a state entry the root tree has documents only.
//   - The commit message is "ledgerdb tx " and the id, even an empty one.
//   - The result echoes TxHash and TxID as given; LoadStreamHead returns the
//     SHA-256 of the stored bytes, whatever TxHash said.
//
// The use cases validate, and never send such a write. A refactor that adds
// checks to the adapter, or derives the names another way, changes what a
// direct caller of this port gets and how older data is named.
func TestCharacterizationPutTxStoresWhatItIsGiven(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repo := t.TempDir()
	store := NewStore(repo)
	if err := store.Init(ctx); err != nil {
		t.Fatalf("Init: %v", err)
	}
	raw := []byte("not a transaction")
	result, err := store.PutTx(ctx, chain.TxWrite{
		StreamPath: `./documents\raw\DOC_x`,
		TxBytes:    raw,
		TxHash:     "not-the-hash",
		Tx:         domain.Transaction{Op: domain.TxOp(99)},
		// A state path without state bytes writes no state entry.
		StatePath: "state/raw/DOC_x",
	})
	if err != nil {
		t.Fatalf("PutTx: %v", err)
	}
	main := charReadMain(t, repo)
	if want := (chain.PutResult{CommitHash: main.hash.String(), TxHash: "not-the-hash", TxID: ""}); result != want {
		t.Fatalf("result %+v, want %+v", result, want)
	}
	gittest.EqualStrings(t, "root tree", main.roots, []string{"0040000 documents"})
	gittest.EqualStrings(t, "tree paths", main.paths, []string{
		"documents/raw/DOC_x/HEAD",
		"documents/raw/DOC_x/tx/0_unknown.txpb",
	})
	if got := main.contents["documents/raw/DOC_x/HEAD"]; got != "tx/0_unknown.txpb\n" {
		t.Fatalf("stream HEAD holds %q", got)
	}
	if got := main.contents["documents/raw/DOC_x/tx/0_unknown.txpb"]; got != string(raw) {
		t.Fatalf("tx file holds %q, want the bytes given", got)
	}
	if main.commit.Message != "ledgerdb tx " {
		t.Fatalf("commit message %q, want %q", main.commit.Message, "ledgerdb tx ")
	}
	sum := sha256.Sum256(raw)
	for _, streamPath := range []string{"documents/raw/DOC_x", `documents\raw\DOC_x`, "./documents/raw/DOC_x"} {
		head, _, err := store.LoadStreamHead(ctx, streamPath)
		if err != nil || head != hex.EncodeToString(sum[:]) {
			t.Fatalf("LoadStreamHead(%q) = %q, %v; want the SHA-256 of the stored bytes", streamPath, head, err)
		}
		blob, err := store.LoadHeadTx(ctx, streamPath)
		if err != nil || blob.Path != "documents/raw/DOC_x/tx/0_unknown.txpb" || string(blob.Bytes) != string(raw) {
			t.Fatalf("LoadHeadTx(%q) = %q %q, %v", streamPath, blob.Path, blob.Bytes, err)
		}
	}
	streams, err := store.ListDocStreams(ctx)
	if err != nil {
		t.Fatalf("ListDocStreams: %v", err)
	}
	gittest.EqualStrings(t, "ListDocStreams", streams, []string{"documents/raw/DOC_x"})
}

// TestCharacterizationSignedWriteLeavesLooseCommit pins how a signed write
// differs on disk from an unsigned one: `git commit-tree -S` writes the
// commit, so it is the one loose object of the write (the trees and blobs
// are still in one pack), and its message ends with the newline git adds,
// which an unsigned commit does not have. Identities and the message text
// are the same.
//
// A refactor of the signing path breaks it by packing or repacking the commit
// (changing which process must flush it), or by building the message another
// way.
func TestCharacterizationSignedWriteLeavesLooseCommit(t *testing.T) {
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
	ctx := context.Background()
	repo := t.TempDir()
	store := rt.NewStore(repo, StoreOptions{SignCommits: true})
	if err := store.Init(ctx); err != nil {
		t.Fatalf("Init: %v", err)
	}
	// git config reads '\' as an escape: a Windows path goes in with '/'.
	for _, kv := range [][2]string{{"gpg.format", "ssh"}, {"user.signingkey", filepath.ToSlash(key)}} {
		if out, err := gitCommand(rt, "-C", repo, "config", kv[0], kv[1]).CombinedOutput(); err != nil {
			t.Fatalf("git config: %v %s", err, out)
		}
	}
	tx := domain.Transaction{TxID: "01CHARSIGNED", Timestamp: 1, Collection: "users", DocID: "s", Op: domain.TxOpPut, Snapshot: []byte(`{"s":1}`)}
	stream := domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID)
	result, err := store.PutTx(ctx, buildTxWrite(t, stream, tx))
	if err != nil {
		t.Fatalf("PutTx (signed): %v", err)
	}

	main := charReadMain(t, repo)
	commit := main.commit
	if main.hash.String() != result.CommitHash || commit.PGPSignature == "" {
		t.Fatalf("main %s (result %s), signature %q", main.hash, result.CommitHash, commit.PGPSignature)
	}
	if commit.Message != "ledgerdb tx 01CHARSIGNED\n" {
		t.Fatalf("signed commit message %q, want the id and the newline git adds", commit.Message)
	}
	if commit.Author.Name != "ledgerdb" || commit.Author.Email != "ledgerdb@local" ||
		commit.Committer.Name != "ledgerdb" || commit.Committer.Email != "ledgerdb@local" {
		t.Fatalf("signed commit by %s / %s", commit.Author.String(), commit.Committer.String())
	}
	if _, offset := commit.Author.When.Zone(); offset != 0 || !commit.Author.When.Equal(commit.Committer.When) {
		t.Fatalf("signed commit times %v / %v, want one UTC time", commit.Author.When, commit.Committer.When)
	}
	gittest.EqualStrings(t, "loose objects of a signed write", charLooseObjects(t, repo), []string{main.hash.String()})
	packs := charPacks(t, repo)
	// Two blobs (the transaction, the stream HEAD) and the seven trees from
	// the root down to tx/; no commit.
	if _, objects := charNewPack(t, map[string]int{}, packs); objects != 9 {
		t.Fatalf("the pack of a signed write holds %d objects, want 9", objects)
	}
}

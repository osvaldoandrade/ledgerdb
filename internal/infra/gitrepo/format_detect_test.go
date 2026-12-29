package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

// formatTestClock keeps tx timestamps (and therefore tx file names) unique
// across helper calls, and numbers the transaction ids. It is shared by the
// whole test binary on purpose: putFormatTestDoc, whose signature tests all
// over the package call, has no state of its own to keep a counter in, and a
// process-wide sequence keeps names unique within every repository. It is
// only ever changed with Add, so concurrent tests use it safely.
var formatTestClock atomic.Int64

// putFormatTestDoc writes one document the way the doc services do (stream
// tx + HEAD + state entry) using the given layout and history mode, through a
// new store of testRuntime with that mode, bound to repoPath. The state entry is the stream tx
// itself, as a put writes it; in append mode the tx is chained to the stream
// head. A failure fails the test.
//
// Time: O(w) | Space: O(w), where w is the cost of one write through the
// store (PutTx) and of the stream head it reads first.
func putFormatTestDoc(t testing.TB, repoPath string, layout domain.StreamLayout, mode domain.HistoryMode, collection, docID string) {
	t.Helper()
	ctx := context.Background()
	store := testRuntime.NewStore(repoPath, StoreOptions{HistoryMode: mode})
	streamPath := domain.StreamPath(layout, collection, docID)

	parent := ""
	if mode != domain.HistoryModeAmend {
		head, err := store.LoadStreamHead(ctx, streamPath)
		if err != nil {
			t.Fatalf("LoadStreamHead: %v", err)
		}
		parent = head
	}
	tx := domain.Transaction{
		TxID:       fmt.Sprintf("01FMT%06d", formatTestClock.Add(1)),
		Timestamp:  time.Now().UnixNano() + formatTestClock.Add(1),
		Collection: collection,
		DocID:      docID,
		Op:         domain.TxOpPut,
		Snapshot:   []byte(fmt.Sprintf(`{"id":%q}`, docID)),
		ParentHash: parent,
	}
	txBytes, err := txv3.Encoder{}.Encode(tx)
	if err != nil {
		t.Fatalf("encode tx: %v", err)
	}
	txHash := hash.SHA256{}.SumHex(txBytes)
	if _, err := store.PutTx(ctx, doc.TxWrite{
		StreamPath:   streamPath,
		TxBytes:      txBytes,
		TxHash:       txHash,
		Tx:           tx,
		StatePath:    domain.StatePath(layout, collection, docID),
		StateTxBytes: txBytes,
		StateTxHash:  txHash,
	}); err != nil {
		t.Fatalf("PutTx %s/%s: %v", collection, docID, err)
	}
}

// initFormatTestRepo creates an empty bare repository without db.yaml, in a
// temporary directory of t, through a store of testRuntime with the default
// options; a failed Init fails the test. Other tests of the package (doctor,
// clone, manifest) start from it too.
//
// Time: O(1) | Space: O(1): Init writes a fixed set of files.
func initFormatTestRepo(t testing.TB) string {
	t.Helper()
	repoPath := t.TempDir()
	if err := NewStore(repoPath).Init(context.Background()); err != nil {
		t.Fatalf("Init: %v", err)
	}
	return repoPath
}

// commitFormatTestFiles commits a tree holding exactly files (path -> content)
// and points ref at it, so tests can craft layouts the writers never produce.
// It is commitFiles for any ref, with string contents (an empty one is an
// empty file, never a directory) and a commit of its own, by test@local at
// 2023-11-14T22:13:20Z with the message "fixture", whose id it returns. The
// objects go through the runtime's cached handle and the ref moves through
// go-git without a reflog line. Any error fails the test.
//
// Time: O(n·d + F) | Space: O(n·d + F), where n is len(files), d the depth
// of the deepest path and F the total size of the contents.
func commitFormatTestFiles(t testing.TB, repoPath string, ref plumbing.ReferenceName, files map[string]string) plumbing.Hash {
	t.Helper()
	repo, release, err := testRuntime.acquireRepo(repoPath)
	if err != nil {
		t.Fatalf("acquireRepo: %v", err)
	}
	defer release()

	contents := make(map[string][]byte, len(files))
	for filePath, content := range files {
		contents[filePath] = []byte(content)
	}
	treeHash := buildTestTree(t, repo.Storer, contents, "")
	sig := object.Signature{Name: "test", Email: "test@local", When: time.Unix(1700000000, 0).UTC()}
	commit := &object.Commit{Author: sig, Committer: sig, Message: "fixture", TreeHash: treeHash}
	obj := repo.Storer.NewEncodedObject()
	if err := commit.Encode(obj); err != nil {
		t.Fatalf("encode commit: %v", err)
	}
	commitHash, err := repo.Storer.SetEncodedObject(obj)
	if err != nil {
		t.Fatalf("store commit: %v", err)
	}
	if err := repo.Storer.SetReference(plumbing.NewHashReference(ref, commitHash)); err != nil {
		t.Fatalf("set ref: %v", err)
	}
	return commitHash
}

// TestDetectStreamFormatEmptyRepository checks that a repository without
// main has no format to detect: Found is false, without an error.
func TestDetectStreamFormatEmptyRepository(t *testing.T) {
	t.Parallel()
	repoPath := initFormatTestRepo(t)

	format, err := testRuntime.DetectStreamFormat(context.Background(), repoPath)
	if err != nil {
		t.Fatalf("DetectStreamFormat: %v", err)
	}
	if format.Found {
		t.Fatalf("expected Found=false for a repository without main, got %+v", format)
	}
}

// TestDetectStreamFormatWithoutDocuments checks that a main without a
// documents/ tree (here a file of that name, and other roots) has no format
// either, and that the result still names the ref it sampled.
func TestDetectStreamFormatWithoutDocuments(t *testing.T) {
	t.Parallel()
	repoPath := initFormatTestRepo(t)
	commitFormatTestFiles(t, repoPath, mainRefName, map[string]string{
		"README.md":                 "not a ledger",
		"documents":                 "a file, not a tree",
		"state/x/HEAD":              "tx/current.txpb\n",
		"other/DOC_x/tx/1_put.txpb": "",
	})

	format, err := testRuntime.DetectStreamFormat(context.Background(), repoPath)
	if err != nil {
		t.Fatalf("DetectStreamFormat: %v", err)
	}
	if format.Found {
		t.Fatalf("expected Found=false, got %+v", format)
	}
	if format.Ref != mainRefName {
		t.Fatalf("expected sampled ref %s, got %q", mainRefName, format.Ref)
	}
}

// TestDetectStreamFormatRecognizesEveryFormat checks that each of the four
// formats (flat or sharded layout, append or amend history) is recognized
// from documents written in it, and that the result counts the collections
// it sampled.
func TestDetectStreamFormatRecognizesEveryFormat(t *testing.T) {
	t.Parallel()
	cases := []struct {
		layout domain.StreamLayout
		mode   domain.HistoryMode
	}{
		{domain.StreamLayoutFlat, domain.HistoryModeAppend},
		{domain.StreamLayoutSharded, domain.HistoryModeAppend},
		{domain.StreamLayoutFlat, domain.HistoryModeAmend},
		{domain.StreamLayoutSharded, domain.HistoryModeAmend},
	}
	for _, tc := range cases {
		t.Run(string(tc.layout)+"_"+string(tc.mode), func(t *testing.T) {
			t.Parallel()
			repoPath := initFormatTestRepo(t)
			putFormatTestDoc(t, repoPath, tc.layout, tc.mode, "users", "u1")
			putFormatTestDoc(t, repoPath, tc.layout, tc.mode, "users", "u2")
			putFormatTestDoc(t, repoPath, tc.layout, tc.mode, "orders", "o1")

			format, err := testRuntime.DetectStreamFormat(context.Background(), repoPath)
			if err != nil {
				t.Fatalf("DetectStreamFormat: %v", err)
			}
			if !format.Found || format.Layout != tc.layout || format.HistoryMode != tc.mode {
				t.Fatalf("expected %s/%s, got %+v", tc.layout, tc.mode, format)
			}
			if format.Collections != 2 {
				t.Fatalf("expected 2 sampled collections, got %d", format.Collections)
			}
		})
	}
}

// TestDetectStreamFormatAppendStreamUpdatedManyTimes checks that a stream of
// several transactions in append mode, the shape of every updated document,
// is still recognized as sharded/append.
func TestDetectStreamFormatAppendStreamUpdatedManyTimes(t *testing.T) {
	t.Parallel()
	repoPath := initFormatTestRepo(t)
	for i := 0; i < 3; i++ {
		putFormatTestDoc(t, repoPath, domain.StreamLayoutSharded, domain.HistoryModeAppend, "users", "u1")
	}

	format, err := testRuntime.DetectStreamFormat(context.Background(), repoPath)
	if err != nil {
		t.Fatalf("DetectStreamFormat: %v", err)
	}
	if format.Layout != domain.StreamLayoutSharded || format.HistoryMode != domain.HistoryModeAppend {
		t.Fatalf("expected sharded/append, got %+v", format)
	}
}

// TestDetectStreamFormatCollectionsDisagreeOnLayout checks that collections
// written in different layouts make the format ambiguous
// (domain.ErrFormatAmbiguous), with both collections and both layouts named
// in the error.
func TestDetectStreamFormatCollectionsDisagreeOnLayout(t *testing.T) {
	t.Parallel()
	repoPath := initFormatTestRepo(t)
	putFormatTestDoc(t, repoPath, domain.StreamLayoutFlat, domain.HistoryModeAppend, "users", "u1")
	putFormatTestDoc(t, repoPath, domain.StreamLayoutSharded, domain.HistoryModeAppend, "orders", "o1")

	_, err := testRuntime.DetectStreamFormat(context.Background(), repoPath)
	if !errors.Is(err, domain.ErrFormatAmbiguous) {
		t.Fatalf("expected ErrFormatAmbiguous, got %v", err)
	}
	for _, want := range []string{"users", "orders", "flat", "sharded"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("expected %q in error, got %v", want, err)
		}
	}
}

// TestDetectStreamFormatCollectionsDisagreeOnHistoryMode checks that
// collections written in different history modes make the format ambiguous
// too.
func TestDetectStreamFormatCollectionsDisagreeOnHistoryMode(t *testing.T) {
	t.Parallel()
	repoPath := initFormatTestRepo(t)
	putFormatTestDoc(t, repoPath, domain.StreamLayoutSharded, domain.HistoryModeAmend, "users", "u1")
	putFormatTestDoc(t, repoPath, domain.StreamLayoutSharded, domain.HistoryModeAppend, "orders", "o1")

	_, err := testRuntime.DetectStreamFormat(context.Background(), repoPath)
	if !errors.Is(err, domain.ErrFormatAmbiguous) {
		t.Fatalf("expected ErrFormatAmbiguous, got %v", err)
	}
}

// TestDetectStreamFormatMixedLayoutsInsideOneCollection covers a sharded
// repository written by a client that silently fell back to the flat layout
// (the bug this detection fixes): it mixes both layouts inside one
// collection. Guessing either layout would hide documents, so it is an
// error, and the error names the collection.
func TestDetectStreamFormatMixedLayoutsInsideOneCollection(t *testing.T) {
	t.Parallel()
	repoPath := initFormatTestRepo(t)
	putFormatTestDoc(t, repoPath, domain.StreamLayoutSharded, domain.HistoryModeAppend, "users", "u1")
	putFormatTestDoc(t, repoPath, domain.StreamLayoutFlat, domain.HistoryModeAppend, "users", "u2")

	_, err := testRuntime.DetectStreamFormat(context.Background(), repoPath)
	if !errors.Is(err, domain.ErrFormatAmbiguous) {
		t.Fatalf("expected ErrFormatAmbiguous, got %v", err)
	}
	if !strings.Contains(err.Error(), "users") {
		t.Fatalf("expected the mixed collection in the error, got %v", err)
	}
}

// TestDetectStreamFormatIgnoresUnrecognizedEntries checks that detection
// skips what is not a stream (files under documents/ or in a collection,
// directories that are neither hex shards nor DOC_<hash>, collections
// without a recognizable stream) and samples nothing under state/, so the
// one valid stream decides the format and only its collection counts.
func TestDetectStreamFormatIgnoresUnrecognizedEntries(t *testing.T) {
	t.Parallel()
	repoPath := initFormatTestRepo(t)
	sharded := domain.StreamPath(domain.StreamLayoutSharded, "users", "u1")
	commitFormatTestFiles(t, repoPath, mainRefName, map[string]string{
		"documents/README.md":                  "file directly under documents/",
		"documents/users/notes.txt":            "file inside a collection",
		"documents/users/notes/HEAD":           "not a stream directory",
		"documents/users/zz/yy/DOC_x/HEAD":     "not hex shards and not a stream name",
		"documents/users/ab/README":            "shard without groups",
		"documents/junk/DOC_tooshort/HEAD":     "collection without recognizable streams",
		"documents/junk/0g/00/DOC_short/HEAD":  "bad shard name",
		sharded + "/HEAD":                      "tx/1_put.txpb\n",
		sharded + "/tx/1_put.txpb":             "tx",
		"state/users/ab/cd/DOC_ignored/HEAD":   "tx/current.txpb\n",
		"state/users/ab/cd/DOC_ignored/tx/cur": "state is not sampled",
	})

	format, err := testRuntime.DetectStreamFormat(context.Background(), repoPath)
	if err != nil {
		t.Fatalf("DetectStreamFormat: %v", err)
	}
	if !format.Found || format.Layout != domain.StreamLayoutSharded || format.HistoryMode != domain.HistoryModeAppend {
		t.Fatalf("expected sharded/append, got %+v", format)
	}
	if format.Collections != 1 {
		t.Fatalf("expected only users to be sampled, got %d collections", format.Collections)
	}
}

// TestDetectStreamFormatAmendMarkerIsCurrentTxFile checks that a stream whose
// only tx file is current.txpb is read as amend history mode, here in the
// flat layout.
func TestDetectStreamFormatAmendMarkerIsCurrentTxFile(t *testing.T) {
	t.Parallel()
	repoPath := initFormatTestRepo(t)
	flat := domain.StreamPath(domain.StreamLayoutFlat, "users", "u1")
	commitFormatTestFiles(t, repoPath, mainRefName, map[string]string{
		flat + "/HEAD":            "tx/current.txpb\n",
		flat + "/tx/current.txpb": "tx",
	})

	format, err := testRuntime.DetectStreamFormat(context.Background(), repoPath)
	if err != nil {
		t.Fatalf("DetectStreamFormat: %v", err)
	}
	if format.Layout != domain.StreamLayoutFlat || format.HistoryMode != domain.HistoryModeAmend {
		t.Fatalf("expected flat/amend, got %+v", format)
	}
}

// TestDetectStreamFormatFallsBackToOriginMain checks that without
// refs/heads/main detection samples refs/remotes/origin/main, as after a
// fetch into a repository whose local branch does not exist yet, and reports
// that ref.
func TestDetectStreamFormatFallsBackToOriginMain(t *testing.T) {
	t.Parallel()
	repoPath := initFormatTestRepo(t)
	putFormatTestDoc(t, repoPath, domain.StreamLayoutSharded, domain.HistoryModeAppend, "users", "u1")

	// Move main to the remote-tracking ref, as after a fetch into a fresh
	// repository whose local branch does not exist yet.
	repo, release, err := testRuntime.acquireRepo(repoPath)
	if err != nil {
		t.Fatalf("acquireRepo: %v", err)
	}
	ref, err := repo.Reference(mainRefName, true)
	if err != nil {
		release()
		t.Fatalf("read main: %v", err)
	}
	if err := repo.Storer.SetReference(plumbing.NewHashReference(formatFallbackRef, ref.Hash())); err != nil {
		release()
		t.Fatalf("set origin/main: %v", err)
	}
	if err := repo.Storer.RemoveReference(mainRefName); err != nil {
		release()
		t.Fatalf("remove main: %v", err)
	}
	release()

	format, err := testRuntime.DetectStreamFormat(context.Background(), repoPath)
	if err != nil {
		t.Fatalf("DetectStreamFormat: %v", err)
	}
	if !format.Found || format.Layout != domain.StreamLayoutSharded || format.Ref != formatFallbackRef.String() {
		t.Fatalf("expected sharded detected on %s, got %+v", formatFallbackRef, format)
	}
}

// TestDetectStreamFormatHonorsContext checks that a cancelled context stops
// detection with context.Canceled.
func TestDetectStreamFormatHonorsContext(t *testing.T) {
	t.Parallel()
	repoPath := initFormatTestRepo(t)
	putFormatTestDoc(t, repoPath, domain.StreamLayoutSharded, domain.HistoryModeAppend, "users", "u1")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := testRuntime.DetectStreamFormat(ctx, repoPath); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

// TestDetectStreamFormatNotARepository checks that a directory that is not a
// repository fails with git.ErrRepositoryNotExists, which the manifest
// resolution tells from other errors to fall back to the defaults.
func TestDetectStreamFormatNotARepository(t *testing.T) {
	t.Parallel()
	_, err := testRuntime.DetectStreamFormat(context.Background(), t.TempDir())
	if !errors.Is(err, git.ErrRepositoryNotExists) {
		t.Fatalf("expected git.ErrRepositoryNotExists, got %v", err)
	}
}

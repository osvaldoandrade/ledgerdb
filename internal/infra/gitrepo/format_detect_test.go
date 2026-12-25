package gitrepo

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/storer"
	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

// formatTestClock keeps tx timestamps (and therefore tx file names) unique
// across helper calls.
var formatTestClock atomic.Int64

// putFormatTestDoc writes one document the way the doc services do (stream
// tx + HEAD + state entry) using the given layout and history mode.
func putFormatTestDoc(t testing.TB, repoPath string, layout domain.StreamLayout, mode domain.HistoryMode, collection, docID string) {
	t.Helper()
	ctx := context.Background()
	store := testRuntime.NewStore(StoreOptions{HistoryMode: mode})
	streamPath := domain.StreamPath(layout, collection, docID)

	parent := ""
	if mode != domain.HistoryModeAmend {
		head, err := store.LoadStreamHead(ctx, repoPath, streamPath)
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
		RepoPath:     repoPath,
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

// initFormatTestRepo creates an empty bare repository without db.yaml.
func initFormatTestRepo(t testing.TB) string {
	t.Helper()
	repoPath := t.TempDir()
	if err := NewStore().Init(context.Background(), repoPath); err != nil {
		t.Fatalf("Init: %v", err)
	}
	return repoPath
}

// commitFormatTestFiles commits a tree holding exactly files (path -> content)
// and points ref at it, so tests can craft layouts the writers never produce.
func commitFormatTestFiles(t testing.TB, repoPath string, ref plumbing.ReferenceName, files map[string]string) plumbing.Hash {
	t.Helper()
	repo, release, err := testRuntime.acquireRepo(repoPath)
	if err != nil {
		t.Fatalf("acquireRepo: %v", err)
	}
	defer release()

	root := &formatTestNode{}
	for filePath, content := range files {
		root.add(strings.Split(filePath, "/"), content)
	}
	treeHash := root.write(t, repo.Storer)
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

type formatTestNode struct {
	files map[string]string
	dirs  map[string]*formatTestNode
}

func (n *formatTestNode) add(parts []string, content string) {
	if len(parts) == 1 {
		if n.files == nil {
			n.files = map[string]string{}
		}
		n.files[parts[0]] = content
		return
	}
	if n.dirs == nil {
		n.dirs = map[string]*formatTestNode{}
	}
	child, ok := n.dirs[parts[0]]
	if !ok {
		child = &formatTestNode{}
		n.dirs[parts[0]] = child
	}
	child.add(parts[1:], content)
}

func (n *formatTestNode) write(t testing.TB, s storer.EncodedObjectStorer) plumbing.Hash {
	t.Helper()
	var entries []object.TreeEntry
	for name, content := range n.files {
		blob := s.NewEncodedObject()
		blob.SetType(plumbing.BlobObject)
		w, err := blob.Writer()
		if err != nil {
			t.Fatalf("blob writer: %v", err)
		}
		if _, err := io.Copy(w, bytes.NewReader([]byte(content))); err != nil {
			t.Fatalf("write blob: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("close blob: %v", err)
		}
		blobHash, err := s.SetEncodedObject(blob)
		if err != nil {
			t.Fatalf("store blob: %v", err)
		}
		entries = append(entries, object.TreeEntry{Name: name, Mode: filemode.Regular, Hash: blobHash})
	}
	for name, child := range n.dirs {
		entries = append(entries, object.TreeEntry{Name: name, Mode: filemode.Dir, Hash: child.write(t, s)})
	}
	sort.Sort(object.TreeEntrySorter(entries))
	obj := s.NewEncodedObject()
	if err := (&object.Tree{Entries: entries}).Encode(obj); err != nil {
		t.Fatalf("encode tree: %v", err)
	}
	treeHash, err := s.SetEncodedObject(obj)
	if err != nil {
		t.Fatalf("store tree: %v", err)
	}
	return treeHash
}

// formatTestStreamDir returns the tree path of a document stream without the
// "documents/" prefix handling of domain.StreamPath (always slash-separated).
func formatTestStreamDir(layout domain.StreamLayout, collection, docID string) string {
	h := domain.HDSHash(collection, docID)
	if layout == domain.StreamLayoutSharded {
		return path.Join(domain.DocumentsRoot, collection, h[0:2], h[2:4], "DOC_"+h)
	}
	return path.Join(domain.DocumentsRoot, collection, "DOC_"+h)
}

func TestDetectStreamFormatEmptyRepository(t *testing.T) {
	repoPath := initFormatTestRepo(t)

	format, err := testRuntime.DetectStreamFormat(context.Background(), repoPath)
	if err != nil {
		t.Fatalf("DetectStreamFormat: %v", err)
	}
	if format.Found {
		t.Fatalf("expected Found=false for a repository without main, got %+v", format)
	}
}

func TestDetectStreamFormatWithoutDocuments(t *testing.T) {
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

func TestDetectStreamFormatRecognizesEveryFormat(t *testing.T) {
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

func TestDetectStreamFormatAppendStreamUpdatedManyTimes(t *testing.T) {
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

func TestDetectStreamFormatCollectionsDisagreeOnLayout(t *testing.T) {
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

func TestDetectStreamFormatCollectionsDisagreeOnHistoryMode(t *testing.T) {
	repoPath := initFormatTestRepo(t)
	putFormatTestDoc(t, repoPath, domain.StreamLayoutSharded, domain.HistoryModeAmend, "users", "u1")
	putFormatTestDoc(t, repoPath, domain.StreamLayoutSharded, domain.HistoryModeAppend, "orders", "o1")

	_, err := testRuntime.DetectStreamFormat(context.Background(), repoPath)
	if !errors.Is(err, domain.ErrFormatAmbiguous) {
		t.Fatalf("expected ErrFormatAmbiguous, got %v", err)
	}
}

// A sharded repository written by a client that silently fell back to the
// flat layout (the bug this detection fixes) mixes both layouts inside one
// collection. Guessing either layout would hide documents, so it is an error.
func TestDetectStreamFormatMixedLayoutsInsideOneCollection(t *testing.T) {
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

func TestDetectStreamFormatIgnoresUnrecognizedEntries(t *testing.T) {
	repoPath := initFormatTestRepo(t)
	sharded := formatTestStreamDir(domain.StreamLayoutSharded, "users", "u1")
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

func TestDetectStreamFormatAmendMarkerIsCurrentTxFile(t *testing.T) {
	repoPath := initFormatTestRepo(t)
	flat := formatTestStreamDir(domain.StreamLayoutFlat, "users", "u1")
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

func TestDetectStreamFormatFallsBackToOriginMain(t *testing.T) {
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

func TestDetectStreamFormatHonorsContext(t *testing.T) {
	repoPath := initFormatTestRepo(t)
	putFormatTestDoc(t, repoPath, domain.StreamLayoutSharded, domain.HistoryModeAppend, "users", "u1")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := testRuntime.DetectStreamFormat(ctx, repoPath); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestDetectStreamFormatNotARepository(t *testing.T) {
	_, err := testRuntime.DetectStreamFormat(context.Background(), t.TempDir())
	if !errors.Is(err, git.ErrRepositoryNotExists) {
		t.Fatalf("expected git.ErrRepositoryNotExists, got %v", err)
	}
}

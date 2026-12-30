package stats

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Characterization tests of `ledgerdb stats` and `ledgerdb diff`. They pin
// the numbers each one computes from what the store returns, the calls it
// makes, and the exact errors, so that a rewrite reports the same figures.

// charStatsStore is a StatsStore that logs every call and can fail any of
// them by name: the characterization tests pin the calls and their order,
// which fakeStatsStore of service_test.go does not record. Like the git
// adapter's, it stands for a store bound to the repository of the service,
// so no call names one.
//
// Concurrency: the log is not guarded. Service calls the store from the
// caller's goroutine, one call at a time, and each test owns its store.
type charStatsStore struct {
	status  domain.RepoStatus
	streams []string
	txs     map[string][]chain.TxBlob
	objects CountObjects
	disk    int64
	ahead   int
	behind  int

	failures map[string]error
	log      []string
}

// call logs a call as "<name>", or "<name> <detail>" for a call with
// arguments, and returns the failure scripted for name, if any.
func (s *charStatsStore) call(name, detail string) error {
	entry := name
	if detail != "" {
		entry += " " + detail
	}
	s.log = append(s.log, entry)
	return s.failures[name]
}

// LoadStatus logs the call and returns the scripted status.
func (s *charStatsStore) LoadStatus(context.Context) (domain.RepoStatus, error) {
	return s.status, s.call("LoadStatus", "")
}

// ListDocStreams logs the call and returns the scripted streams.
func (s *charStatsStore) ListDocStreams(context.Context) ([]string, error) {
	return s.streams, s.call("ListDocStreams", "")
}

// LoadStreamTxs logs the call and returns the scripted tx files of
// streamPath.
func (s *charStatsStore) LoadStreamTxs(_ context.Context, streamPath string) ([]chain.TxBlob, error) {
	return s.txs[streamPath], s.call("LoadStreamTxs", streamPath)
}

// CountObjects logs the call and returns the scripted object counts.
func (s *charStatsStore) CountObjects(context.Context) (CountObjects, error) {
	return s.objects, s.call("CountObjects", "")
}

// RepoDiskBytes logs the call and returns the scripted disk size.
func (s *charStatsStore) RepoDiskBytes(context.Context) (int64, error) {
	return s.disk, s.call("RepoDiskBytes", "")
}

// AheadBehind logs the call with both refs and returns the scripted
// distance.
func (s *charStatsStore) AheadBehind(_ context.Context, localRef, remoteRef string) (int, int, error) {
	return s.ahead, s.behind, s.call("AheadBehind", localRef+" "+remoteRef)
}

// charTimestamps decodes a blob "ts:<n>" into a tx with that timestamp and
// fails on anything else. It is not fakes.MapDecoder, which needs a table of
// every blob: these tests write the timestamp into the blob itself.
type charTimestamps struct{}

// Decode parses "ts:<n>" into a transaction with timestamp n.
func (charTimestamps) Decode(data []byte) (domain.Transaction, error) {
	var ts int64
	if _, err := fmt.Sscanf(string(data), "ts:%d", &ts); err != nil {
		return domain.Transaction{}, errors.New("not a tx")
	}
	return domain.Transaction{Timestamp: ts}, nil
}

// charBlobs returns one tx file per content, without paths.
//
// Time: O(n) | Space: O(n), where n is the total length of contents.
func charBlobs(contents ...string) []chain.TxBlob {
	blobs := make([]chain.TxBlob, 0, len(contents))
	for _, content := range contents {
		blobs = append(blobs, chain.TxBlob{Bytes: []byte(content)})
	}
	return blobs
}

// charAbs returns path made absolute the way a driver resolves a repository
// path before it binds the services; it fails the test when the working
// directory cannot be read.
//
// Time: O(n) | Space: O(n), where n is the length of path (a relative path
// also costs a system call for the working directory).
func charAbs(t *testing.T, path string) string {
	t.Helper()
	abs, err := filepath.Abs(path)
	if err != nil {
		t.Fatalf("abs: %v", err)
	}
	return abs
}

// TestCharStatsErrorTexts pins the text of the exported errors.
func TestCharStatsErrorTexts(t *testing.T) {
	if ErrRefRequired.Error() != "ref is required" || ErrInvalidLimit.Error() != "limit must be >= 0" {
		t.Fatalf("error texts: %q, %q", ErrRefRequired, ErrInvalidLimit)
	}
}

// TestCharStatsResult pins the whole result of `stats` for a fixed
// repository, and the calls behind it. The result names the repository path
// the service is bound to (made absolute by the driver, as charAbs does);
// status, disk size and object counts are passed through; streams
// are grouped by the collection in their path; a collection's depth figures
// come from the number of tx files per stream and its last timestamp from
// the newest tx that decodes; the collections are sorted by name; and the
// replication counts compare refs/heads/main with refs/remotes/origin/main.
// HasRemote is always true, also when there is no remote: the store cannot
// tell, and the renderer prints the zeros.
func TestCharStatsResult(t *testing.T) {
	created := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
	manifest := domain.Manifest{Version: 2, Name: "ledger", CreatedAt: created, StreamLayout: domain.StreamLayoutSharded, HistoryMode: domain.HistoryModeAppend, AppliedMigrations: []string{"0001_users"}}
	store := &charStatsStore{
		status: domain.RepoStatus{Path: "ignored", IsBare: true, HasHead: true, HeadHash: "abc123", HasManifest: true, Manifest: manifest},
		streams: []string{
			"documents/users/aa/bb/DOC_1",
			"documents/users/cc/dd/DOC_2",
			"documents/users/ee/ff/DOC_3",
		},
		txs: map[string][]chain.TxBlob{
			"documents/users/aa/bb/DOC_1": charBlobs("ts:10", "ts:30", "garbage"),
			"documents/users/cc/dd/DOC_2": charBlobs("ts:20"),
			"documents/users/ee/ff/DOC_3": charBlobs("garbage", "more garbage", "ts:5", "ts:7"),
		},
		objects: CountObjects{LooseObjects: 12, PackCount: 3, SizeBytes: 4096, SizePackKB: 77},
		disk:    123456,
		ahead:   2,
		behind:  1,
	}
	repoPath := charAbs(t, "the/repo")

	result, err := NewService(repoPath, store, chain.Codecs{Decoder: charTimestamps{}}).Stats(context.Background(), Options{})
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	want := Result{
		RepoPath: repoPath, Manifest: manifest, HasManifest: true, HasHead: true, HeadHash: "abc123",
		DiskBytes: 123456, CountObjects: CountObjects{LooseObjects: 12, PackCount: 3, SizeBytes: 4096, SizePackKB: 77},
		Collections: []CollectionStat{{Name: "users", DocCount: 3, LastTimestamp: 30, AvgChainDepth: 8.0 / 3.0, MaxChainDepth: 4, SampledStreams: 3}},
		Ahead:       2, Behind: 1, HasRemote: true,
	}
	if !reflect.DeepEqual(result, want) {
		t.Fatalf("result:\n got %+v\nwant %+v", result, want)
	}
	wantLog := []string{
		"LoadStatus",
		"RepoDiskBytes",
		"CountObjects",
		"ListDocStreams",
		"LoadStreamTxs documents/users/aa/bb/DOC_1",
		"LoadStreamTxs documents/users/cc/dd/DOC_2",
		"LoadStreamTxs documents/users/ee/ff/DOC_3",
		"AheadBehind refs/heads/main refs/remotes/origin/main",
	}
	if !reflect.DeepEqual(store.log, wantLog) {
		t.Fatalf("store calls:\n got %q\nwant %q", store.log, wantLog)
	}

	// An empty repository: no collections (an empty list, not nil) and zeros.
	empty := &charStatsStore{}
	result, err = NewService(repoPath, empty, chain.Codecs{Decoder: charTimestamps{}}).Stats(context.Background(), Options{})
	if err != nil || !reflect.DeepEqual(result, Result{RepoPath: repoPath, Collections: []CollectionStat{}, HasRemote: true}) {
		t.Fatalf("Stats of an empty repository = %+v, %v", result, err)
	}
}

// TestCharStatsErrors pins that every failure of the store ends `stats`
// with that error as it is and an empty result, and in which order the
// store is asked, which decides the error reported when several things are
// broken. A service bound to an empty repository path refuses before the
// store is reached.
func TestCharStatsErrors(t *testing.T) {
	boom := errors.New("boom")
	for _, tc := range []struct {
		failing  string
		wantLast string
		wantLen  int
	}{
		{"LoadStatus", "LoadStatus", 1},
		{"RepoDiskBytes", "RepoDiskBytes", 2},
		{"CountObjects", "CountObjects", 3},
		{"ListDocStreams", "ListDocStreams", 4},
		{"LoadStreamTxs", "LoadStreamTxs", 5},
		{"AheadBehind", "AheadBehind", 6},
	} {
		store := &charStatsStore{
			streams:  []string{"documents/users/DOC_1"},
			txs:      map[string][]chain.TxBlob{"documents/users/DOC_1": charBlobs("ts:1")},
			failures: map[string]error{tc.failing: boom},
		}
		result, err := NewService("repo", store, chain.Codecs{Decoder: charTimestamps{}}).Stats(context.Background(), Options{})
		if err != boom || !reflect.DeepEqual(result, Result{}) {
			t.Errorf("%s failing: Stats = %+v, %v", tc.failing, result, err)
		}
		if len(store.log) != tc.wantLen {
			t.Errorf("%s failing: %d store calls (%q), want %d", tc.failing, len(store.log), store.log, tc.wantLen)
		}
	}

	untouched := &charStatsStore{}
	for _, repoPath := range []string{"", " \t"} {
		if _, err := NewService(repoPath, untouched, chain.Codecs{Decoder: charTimestamps{}}).Stats(context.Background(), Options{}); err != domain.ErrRepoPathRequired {
			t.Errorf("Stats bound to %q = %v", repoPath, err)
		}
	}
	if len(untouched.log) != 0 {
		t.Fatalf("the store was called without a repository path: %q", untouched.log)
	}

	// A cancelled context is noticed while the streams are looked at.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	listed := &charStatsStore{streams: []string{"documents/users/DOC_1"}}
	if _, err := NewService("repo", listed, chain.Codecs{Decoder: charTimestamps{}}).Stats(ctx, Options{}); err != context.Canceled {
		t.Fatalf("Stats with a cancelled context = %v", err)
	}
	if last := listed.log[len(listed.log)-1]; last != "ListDocStreams" {
		t.Fatalf("the last store call before the cancellation was noticed: %q", last)
	}
}

// charCancellingStore cancels a context the first time a stream is read.
type charCancellingStore struct {
	*charStatsStore
	cancel context.CancelFunc
}

// LoadStreamTxs cancels the context, then reads the stream as the wrapped
// store does.
func (s charCancellingStore) LoadStreamTxs(ctx context.Context, streamPath string) ([]chain.TxBlob, error) {
	s.cancel()
	return s.charStatsStore.LoadStreamTxs(ctx, streamPath)
}

// TestCharStatsStopsWhenCancelledMidway pins that a cancellation arriving
// while the streams are being read ends `stats` with the context's error
// instead of a partial result: it is noticed before the txs of the stream
// just read are decoded and, for a stream without txs, before the next
// stream is read. Stats over a large repository reads every stream, so this
// is what makes Ctrl-C take effect.
func TestCharStatsStopsWhenCancelledMidway(t *testing.T) {
	for name, firstStream := range map[string][]chain.TxBlob{"a stream with txs": charBlobs("ts:1"), "a stream without txs": nil} {
		ctx, cancel := context.WithCancel(context.Background())
		store := &charStatsStore{
			streams: []string{"documents/users/DOC_1", "documents/users/DOC_2"},
			txs:     map[string][]chain.TxBlob{"documents/users/DOC_1": firstStream, "documents/users/DOC_2": charBlobs("ts:2")},
		}
		result, err := NewService("repo", charCancellingStore{charStatsStore: store, cancel: cancel}, chain.Codecs{Decoder: charTimestamps{}}).Stats(ctx, Options{})
		cancel()
		if err != context.Canceled || !reflect.DeepEqual(result, Result{}) {
			t.Errorf("%s: Stats = %+v, %v", name, result, err)
		}
		if last := store.log[len(store.log)-1]; last != "LoadStreamTxs documents/users/DOC_1" {
			t.Errorf("%s: the store was still called after the cancellation: %q", name, store.log)
		}
	}
}

// TestCharStatsStreamRules pins how streams become collection figures. A
// stream counts when its path is documents/<collection>/... with at least
// three parts, in either layout; state entries and anything else are
// ignored. The collection option, trimmed, keeps one collection. Streams
// without tx files count as documents but not in the depth figures. The
// sample option looks only at the first N streams of a collection in
// listing order (an empty one among them uses up its place), while the
// document count stays complete; zero or a negative number means all.
func TestCharStatsStreamRules(t *testing.T) {
	store := func() *charStatsStore {
		return &charStatsStore{
			streams: []string{
				"documents/users/aa/bb/DOC_1", // sharded
				"documents/users/DOC_2",       // flat
				"documents/users/DOC_3",
				"documents/users/DOC_4",
				"documents/orders/DOC_5",
				"documents/Users/DOC_6", // another collection: names are case-sensitive
				"documents/empty/DOC_7",
				"documents/users", // too short
				"documents",
				"",
				"state/users/aa/bb/DOC_1",
				"other/users/DOC_8",
				"documents//DOC_9",
			},
			txs: map[string][]chain.TxBlob{
				"documents/users/aa/bb/DOC_1": nil, // a stream without tx files
				"documents/users/DOC_2":       charBlobs("ts:40", "ts:10"),
				"documents/users/DOC_3":       charBlobs("ts:20", "ts:21", "ts:22", "ts:23"),
				"documents/users/DOC_4":       charBlobs("ts:99"),
				"documents/orders/DOC_5":      charBlobs("garbage"),
				"documents/Users/DOC_6":       charBlobs("ts:7"),
			},
		}
	}
	all := []CollectionStat{
		{Name: "Users", DocCount: 1, LastTimestamp: 7, AvgChainDepth: 1, MaxChainDepth: 1, SampledStreams: 1},
		{Name: "empty", DocCount: 1},
		{Name: "orders", DocCount: 1, AvgChainDepth: 1, MaxChainDepth: 1, SampledStreams: 1},
		{Name: "users", DocCount: 4, LastTimestamp: 99, AvgChainDepth: 7.0 / 3.0, MaxChainDepth: 4, SampledStreams: 3},
	}
	for _, tc := range []struct {
		name string
		opts Options
		want []CollectionStat
	}{
		{"everything", Options{}, all},
		{"negative sample", Options{SampleStreams: -1}, all},
		{"one collection", Options{Collection: " users "}, all[3:]},
		{"a collection without streams", Options{Collection: "nobody"}, []CollectionStat{}},
		{"sample of one: the empty stream", Options{Collection: "users", SampleStreams: 1}, []CollectionStat{{Name: "users", DocCount: 4}}},
		{"sample of two", Options{Collection: "users", SampleStreams: 2},
			[]CollectionStat{{Name: "users", DocCount: 4, LastTimestamp: 40, AvgChainDepth: 2, MaxChainDepth: 2, SampledStreams: 1}}},
		{"sample of three", Options{Collection: "users", SampleStreams: 3},
			[]CollectionStat{{Name: "users", DocCount: 4, LastTimestamp: 40, AvgChainDepth: 3, MaxChainDepth: 4, SampledStreams: 2}}},
		{"sample beyond the collection", Options{Collection: "users", SampleStreams: 50}, all[3:]},
	} {
		s := store()
		result, err := NewService("repo", s, chain.Codecs{Decoder: charTimestamps{}}).Stats(context.Background(), tc.opts)
		if err != nil || !reflect.DeepEqual(result.Collections, tc.want) {
			t.Errorf("%s: collections = %+v, %v; want %+v", tc.name, result.Collections, err, tc.want)
		}
		// StatsStore no longer declares LoadStreamHead and charStatsStore no
		// longer logs it, so this check can fire only if the port regains the
		// method and the fake logs it again. It stays as it was written: it
		// pins that stats reads no stream head.
		for _, entry := range s.log {
			if entry == "LoadStreamHead documents/users/DOC_2" {
				t.Errorf("%s: stats read a stream head", tc.name)
			}
		}
	}

	// The sample bounds how many streams are read.
	s := store()
	if _, err := NewService("repo", s, chain.Codecs{Decoder: charTimestamps{}}).Stats(context.Background(), Options{Collection: "users", SampleStreams: 2}); err != nil {
		t.Fatalf("Stats: %v", err)
	}
	var read []string
	for _, entry := range s.log {
		if stream, ok := strings.CutPrefix(entry, "LoadStreamTxs "); ok {
			read = append(read, stream)
		}
	}
	if !reflect.DeepEqual(read, []string{"documents/users/aa/bb/DOC_1", "documents/users/DOC_2"}) {
		t.Fatalf("streams read with a sample of two: %q", read)
	}
}

// charDiffStore is a DiffStore over a scripted history: refs resolve to
// commits, a commit lists the commits reachable from it, and each commit
// holds tx records. Unlike fakeDiffStore of diff_service_test.go it logs
// every call, and a ref it does not know resolves to "", an empty side. Like
// the git adapter's, it stands for a store bound to the repository of the
// service, so no call names one.
//
// Concurrency: as charStatsStore, for DiffService.
type charDiffStore struct {
	refs     map[string]string
	history  map[string][]string
	txs      map[string][]TxRecord
	failures map[string]error
	log      []string
}

// ResolveRefHash logs the call and returns the commit scripted for ref, or
// the failure scripted for it.
func (s *charDiffStore) ResolveRefHash(_ context.Context, ref string) (string, error) {
	s.log = append(s.log, "ResolveRefHash "+ref)
	if err := s.failures["ResolveRefHash "+ref]; err != nil {
		return "", err
	}
	return s.refs[ref], nil
}

// CommitsInRange logs the call and returns the history scripted for to, or
// the failure scripted for it.
func (s *charDiffStore) CommitsInRange(_ context.Context, from, to string) ([]string, error) {
	s.log = append(s.log, fmt.Sprintf("CommitsInRange %q %s", from, to))
	if err := s.failures["CommitsInRange "+to]; err != nil {
		return nil, err
	}
	return s.history[to], nil
}

// CollectCommitTxs logs the call and returns the records scripted for
// commitHash, or the failure scripted for it.
func (s *charDiffStore) CollectCommitTxs(_ context.Context, commitHash string) ([]TxRecord, error) {
	s.log = append(s.log, "CollectCommitTxs "+commitHash)
	if err := s.failures["CollectCommitTxs "+commitHash]; err != nil {
		return nil, err
	}
	return s.txs[commitHash], nil
}

// charTx returns a tx record of the given document, operation, hash and
// timestamp.
func charTx(collection, docID string, op domain.TxOp, hash string, ts int64) TxRecord {
	return TxRecord{Collection: collection, DocID: docID, Op: op, TxHash: hash, Timestamp: ts}
}

// charDiffHistory is two commits: "old" is reachable from both refs, "new"
// only from the second. Each document's name says what happens to it. Every
// call returns a new store, so a test may script failures on it.
func charDiffHistory() *charDiffStore {
	put, patch, del := domain.TxOpPut, domain.TxOpPatch, domain.TxOpDelete
	return &charDiffStore{
		refs:    map[string]string{"v1": "commit-old", "main": "commit-new"},
		history: map[string][]string{"commit-old": {"commit-old"}, "commit-new": {"commit-old", "commit-new"}},
		txs: map[string][]TxRecord{
			"commit-old": {
				charTx("users", "unchanged", put, "h-unchanged", 10),
				charTx("users", "changed", put, "h-changed-1", 10),
				charTx("users", "deleted", put, "h-deleted-1", 10),
				charTx("users", "was-deleted", del, "h-was-deleted-1", 10),
				charTx("users", "stays-deleted", del, "h-stays-deleted-1", 10),
				charTx("users", "resurrected", del, "h-resurrected-1", 10),
				charTx("quiet", "same", put, "h-same", 10),
				charTx("graves", "dead", del, "h-dead", 10),
			},
			"commit-new": {
				charTx("users", "changed", patch, "h-changed-2", 20),
				charTx("users", "deleted", del, "h-deleted-2", 20),
				charTx("users", "stays-deleted", del, "h-stays-deleted-2", 20),
				charTx("users", "resurrected", put, "h-resurrected-2", 20),
				charTx("users", "added", put, "h-added", 20),
				charTx("users", "born-dead", del, "h-born-dead", 20),
				charTx("items", "new", put, "h-new", 20),
				charTx("ghosts", "never-alive", del, "h-never-alive", 20),
			},
		},
	}
}

// TestCharDiffResult pins the whole result of `diff` between two refs of a
// fixed history, and the calls behind it. Each side is the newest tx per
// document over all commits reachable from the ref. A document is added
// when only the second side has it alive; changed when both have it with
// different hashes and the second is alive (also when the first was a
// tombstone, which reads as a change, not as an addition); removed when the
// second side has a tombstone over a live document. A document that is a
// tombstone on both sides, or only ever a tombstone, is not reported. Every
// collection that has a document on the second side, alive or not, is
// listed, even with nothing to report, sorted by name, with entries sorted
// by document id.
func TestCharDiffResult(t *testing.T) {
	store := charDiffHistory()
	result, err := NewDiffService(charAbs(t, "the/repo"), store).Diff(context.Background(), " v1 ", " main\n", DiffOptions{})
	if err != nil {
		t.Fatalf("Diff: %v", err)
	}
	want := DiffResult{
		RefA: "v1", RefB: "main", HashA: "commit-old", HashB: "commit-new",
		Collections: []DiffCollectionSummary{
			{Collection: "ghosts"},
			{Collection: "graves"},
			{Collection: "items", Added: []DiffEntry{{Collection: "items", DocID: "new", ToHash: "h-new"}}, AddedTotal: 1},
			{Collection: "quiet"},
			{
				Collection: "users",
				Added:      []DiffEntry{{Collection: "users", DocID: "added", ToHash: "h-added"}},
				Changed: []DiffEntry{
					{Collection: "users", DocID: "changed", FromHash: "h-changed-1", ToHash: "h-changed-2"},
					{Collection: "users", DocID: "resurrected", FromHash: "h-resurrected-1", ToHash: "h-resurrected-2"},
				},
				Removed:    []DiffEntry{{Collection: "users", DocID: "deleted", FromHash: "h-deleted-1", ToHash: "h-deleted-2"}},
				AddedTotal: 1, ChangedAll: 2, RemovedAll: 1,
			},
		},
	}
	if !reflect.DeepEqual(result, want) {
		t.Fatalf("result:\n got %+v\nwant %+v", result, want)
	}
	// "commit-old" is reachable from both refs, as every commit of the first
	// ref is: its records are read once, for the first side, whose fold the
	// second side starts from.
	wantLog := []string{
		"ResolveRefHash v1",
		"ResolveRefHash main",
		`CommitsInRange "" commit-old`,
		"CollectCommitTxs commit-old",
		`CommitsInRange "" commit-new`,
		"CollectCommitTxs commit-new",
	}
	if !reflect.DeepEqual(store.log, wantLog) {
		t.Fatalf("store calls:\n got %q\nwant %q", store.log, wantLog)
	}

	// The other way round, documents that exist only on the first side are
	// removed, with no hash on the second side, and its tombstones are
	// skipped: "ghosts", which the first side only knows as a tombstone and
	// the second not at all, is no longer listed.
	reverse, err := NewDiffService("repo", charDiffHistory()).Diff(context.Background(), "main", "v1", DiffOptions{Collection: " users "})
	if err != nil {
		t.Fatalf("Diff reversed: %v", err)
	}
	wantReverse := []DiffCollectionSummary{{
		Collection: "users",
		Changed:    []DiffEntry{{Collection: "users", DocID: "changed", FromHash: "h-changed-2", ToHash: "h-changed-1"}, {Collection: "users", DocID: "deleted", FromHash: "h-deleted-2", ToHash: "h-deleted-1"}},
		Removed: []DiffEntry{
			{Collection: "users", DocID: "added", FromHash: "h-added"},
			{Collection: "users", DocID: "resurrected", FromHash: "h-resurrected-2", ToHash: "h-resurrected-1"},
		},
		ChangedAll: 2, RemovedAll: 2,
	}}
	if !reflect.DeepEqual(reverse.Collections, wantReverse) {
		t.Fatalf("reversed:\n got %+v\nwant %+v", reverse.Collections, wantReverse)
	}
	whole, err := NewDiffService("repo", charDiffHistory()).Diff(context.Background(), "main", "v1", DiffOptions{})
	if err != nil {
		t.Fatalf("Diff reversed: %v", err)
	}
	var names []string
	for _, summary := range whole.Collections {
		names = append(names, summary.Collection)
	}
	if !reflect.DeepEqual(names, []string{"graves", "items", "quiet", "users"}) {
		t.Fatalf("collections of the reversed diff = %v", names)
	}
}

// TestCharDiffNewestTxWins pins how the state of one side is folded from
// its commits: per document the tx with the greatest timestamp wins,
// whatever commit it is in, and between equal timestamps the greater tx
// hash. The order of the commits and of the txs inside them does not
// matter, so the diff is stable however the store walks history.
func TestCharDiffNewestTxWins(t *testing.T) {
	put := domain.TxOpPut
	store := &charDiffStore{
		refs:    map[string]string{"a": "", "b": "tip"},
		history: map[string][]string{"tip": {"c3", "c1", "c2"}},
		txs: map[string][]TxRecord{
			"c1": {charTx("users", "by-time", put, "h-oldest", 10), charTx("users", "tie", put, "h-bbb", 50)},
			"c2": {charTx("users", "by-time", put, "h-newest", 30), charTx("users", "tie", put, "h-ccc", 50), charTx("users", "tie", put, "h-aaa", 50)},
			"c3": {charTx("users", "by-time", put, "h-middle", 20), charTx("users", "tie", put, "h-ccc", 50)},
		},
	}
	result, err := NewDiffService("repo", store).Diff(context.Background(), "a", "b", DiffOptions{})
	if err != nil {
		t.Fatalf("Diff: %v", err)
	}
	want := []DiffCollectionSummary{{
		Collection: "users",
		Added:      []DiffEntry{{Collection: "users", DocID: "by-time", ToHash: "h-newest"}, {Collection: "users", DocID: "tie", ToHash: "h-ccc"}},
		AddedTotal: 2,
	}}
	if !reflect.DeepEqual(result.Collections, want) || result.HashA != "" || result.HashB != "tip" {
		t.Fatalf("result = %+v, want %+v", result, want)
	}
	// A ref that resolves to nothing is an empty side: its history is not read.
	for _, entry := range store.log {
		if entry == `CommitsInRange "" ` {
			t.Fatalf("the history of an unresolved ref was read: %q", store.log)
		}
	}
}

// TestCharDiffLimit pins the limit: it caps the entries listed per kind and
// per collection, while the totals keep counting everything, and it is
// echoed in the result; zero means no cap. Which entries are listed is not
// pinned, because today it is not determined: the cap is applied while
// walking a map, before the entries are sorted, so the same diff can list
// different documents on each run. Only what holds on every run is
// asserted here.
func TestCharDiffLimit(t *testing.T) {
	put, del := domain.TxOpPut, domain.TxOpDelete
	store := &charDiffStore{
		refs:    map[string]string{"a": "old", "b": "new"},
		history: map[string][]string{"old": {"old"}, "new": {"old", "new"}},
		txs:     map[string][]TxRecord{},
	}
	for i := range 5 {
		id := fmt.Sprintf("%d", i)
		store.txs["old"] = append(store.txs["old"], charTx("users", "changed-"+id, put, "h1-"+id, 1), charTx("users", "removed-"+id, put, "h1r-"+id, 1))
		store.txs["new"] = append(store.txs["new"], charTx("users", "changed-"+id, put, "h2-"+id, 2), charTx("users", "removed-"+id, del, "h2r-"+id, 2),
			charTx("users", "added-"+id, put, "h-"+id, 2), charTx("items", "added-"+id, put, "hi-"+id, 2))
	}
	for _, tc := range []struct {
		limit      int
		wantListed int
	}{{0, 5}, {1, 1}, {3, 3}, {5, 5}, {9, 5}} {
		result, err := NewDiffService("repo", store).Diff(context.Background(), "a", "b", DiffOptions{Limit: tc.limit})
		if err != nil || result.Limit != tc.limit || len(result.Collections) != 2 {
			t.Fatalf("limit %d: %+v, %v", tc.limit, result, err)
		}
		items, users := result.Collections[0], result.Collections[1]
		if items.AddedTotal != 5 || users.AddedTotal != 5 || users.ChangedAll != 5 || users.RemovedAll != 5 {
			t.Errorf("limit %d: totals %+v and %+v", tc.limit, items, users)
		}
		for kind, entries := range map[string][]DiffEntry{"items added": items.Added, "users added": users.Added, "users changed": users.Changed, "users removed": users.Removed} {
			if len(entries) != tc.wantListed || !sort.SliceIsSorted(entries, func(i, j int) bool { return entries[i].DocID < entries[j].DocID }) {
				t.Errorf("limit %d: %s lists %d entries (%+v), want %d sorted by id", tc.limit, kind, len(entries), entries, tc.wantListed)
			}
		}
	}
}

// TestCharDiffErrors pins the checks and failures of `diff`, in order: a
// ref that is empty after trimming, a negative limit, an empty bound
// repository path, then every store call, whose error comes back as it is
// with an empty result. A cancelled context is noticed when a side has a
// commit to read.
func TestCharDiffErrors(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		repoPath, refA, refB string
		limit                int
		want                 error
	}{
		{"repo", "", "b", 0, ErrRefRequired},
		{"repo", "a", " \t", 0, ErrRefRequired},
		{"", "", "", -1, ErrRefRequired},
		{"", "a", "b", -1, ErrInvalidLimit},
		{"repo", "a", "b", -5, ErrInvalidLimit},
		{"", "a", "b", 0, domain.ErrRepoPathRequired},
		{"  ", "a", "b", 3, domain.ErrRepoPathRequired},
	} {
		store := charDiffHistory()
		result, err := NewDiffService(tc.repoPath, store).Diff(ctx, tc.refA, tc.refB, DiffOptions{Limit: tc.limit})
		if err != tc.want || !reflect.DeepEqual(result, DiffResult{}) || len(store.log) != 0 {
			t.Errorf("Diff bound to %q (%q, %q, limit %d) = %+v, %v; want %v and no store call", tc.repoPath, tc.refA, tc.refB, tc.limit, result, err, tc.want)
		}
	}

	boom := errors.New("boom")
	for _, tc := range []struct {
		failing   string
		wantCalls int
	}{
		{"ResolveRefHash v1", 1},
		{"ResolveRefHash main", 2},
		{"CommitsInRange commit-old", 3},
		{"CollectCommitTxs commit-old", 4},
		{"CommitsInRange commit-new", 5},
		{"CollectCommitTxs commit-new", 6}, // "commit-old" is not read again for the second side
	} {
		store := charDiffHistory()
		store.failures = map[string]error{tc.failing: boom}
		result, err := NewDiffService("repo", store).Diff(ctx, "v1", "main", DiffOptions{})
		if err != boom || !reflect.DeepEqual(result, DiffResult{}) || len(store.log) != tc.wantCalls {
			t.Errorf("%s failing: Diff = %+v, %v after %d call(s) %q", tc.failing, result, err, len(store.log), store.log)
		}
	}

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	store := charDiffHistory()
	if _, err := NewDiffService("repo", store).Diff(cancelled, "v1", "main", DiffOptions{}); err != context.Canceled || len(store.log) != 3 {
		t.Fatalf("Diff with a cancelled context = %v after %q", err, store.log)
	}
}

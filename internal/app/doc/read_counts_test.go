package doc

import (
	"context"
	"fmt"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/memstore"
)

// countedStore is a memstore.Store that also counts the transactions
// LoadHeadTx and LoadStreamTxs hand out; the memstore.Store counts those its
// walk hands out (WalkVisits) and its full loads (FullLoads).
type countedStore struct {
	*memstore.Store
	entries int // transactions LoadHeadTx returned: a state entry, or the head of a stream
	loaded  int // transactions LoadStreamTxs returned
}

// LoadHeadTx counts the transaction it returns.
func (c *countedStore) LoadHeadTx(ctx context.Context, streamPath string) (chain.TxBlob, error) {
	blob, err := c.Store.LoadHeadTx(ctx, streamPath)
	if err == nil {
		c.entries++
	}
	return blob, err
}

// LoadStreamTxs counts the transactions it returns.
func (c *countedStore) LoadStreamTxs(ctx context.Context, streamPath string) ([]chain.TxBlob, error) {
	blobs, err := c.Store.LoadStreamTxs(ctx, streamPath)
	c.loaded += len(blobs)
	return blobs, err
}

// blobReads is what a use case read from the store, in transactions: those
// a walk handed it, those it got as the head of a stream or as a state
// entry, and those of full loads of a stream.
type blobReads struct {
	walked, entries, loaded int
}

// TestUseCasesReadOnlyWhatTheyNeed pins how many transactions every read
// and write use case of the package reads from the store, on the stream a
// document that lived long has: a PUT, 400 patches, a snapshot (`maintenance
// snapshot` writes one) and five patches after it, 407 transactions. It
// runs each use case on that stream alone (a document whose state entry is
// gone, so that the stream answers) and with the state entry every write
// leaves beside it.
//
// The counts are the guard of the rule that a snapshot bounds what a use
// case reads: none depends on the 401 transactions below the snapshot, and
// a use case that starts to read the whole stream (407 through a full load,
// or the walk past the snapshot) fails here, whatever the benchmarks of
// short streams say. A count that goes down corrects the table; one that
// goes up is a slower use case.
func TestUseCasesReadOnlyWhatTheyNeed(t *testing.T) {
	ctx := context.Background()
	const before, after = 400, 5
	codecs := chain.Codecs{Canonicalizer: realCanon, Encoder: realEncoder, Decoder: realDecoder, Patcher: realPatcher, Hasher: realHasher, Clock: newTickClock(), IDs: newSeqIDs()}
	layout, mode := domain.StreamLayoutSharded, domain.HistoryModeAppend

	// seed writes the stream, and the state entry when asked, and returns
	// the store with the log entry of the third newest transaction, which
	// the reverts name, and the cursor a first page of three ends with.
	seed := func(t *testing.T, state bool) (*countedStore, LogEntry, string) {
		t.Helper()
		store := &countedStore{Store: memstore.New()}
		w := seedLongStream(t, store.Store, "doc", before, after)
		if state {
			doc := fmt.Sprintf(`{"n":%d,"snap":true}`, before+after)
			entry, err := realEncoder.Encode(domain.Transaction{
				TxID: "01STATE", Timestamp: w.TS, Collection: "users", DocID: "doc", Op: domain.TxOpMerge, Snapshot: []byte(doc),
			})
			if err != nil {
				t.Fatalf("encode the state entry: %v", err)
			}
			store.Put(domain.StatePath(layout, "users", "doc"), domain.TxCompactFile, entry)
		}
		page, err := newLog(store.Store).LogPaginated(ctx, "users", "doc", LogOptions{Limit: 3})
		if err != nil || len(page.Entries) != 3 || page.NextCursor == "" {
			t.Fatalf("first page of the seed: %+v, %v", page, err)
		}
		store.WalkVisits, store.FullLoads = 0, 0
		return store, page.Entries[2], page.NextCursor
	}
	ports := func(store *countedStore) Ports { return Ports{Read: store, Write: store} }

	cases := []struct {
		name string
		run  func(store *countedStore, third LogEntry, cursor string) error
		// stream: on the stream alone; state: with its state entry.
		stream, state blobReads
	}{
		{name: "get", stream: blobReads{walked: 6}, state: blobReads{entries: 1},
			run: func(store *countedStore, _ LogEntry, _ string) error {
				_, err := NewGetService("repo", ports(store), codecs, layout).Get(ctx, "users", "doc")
				return err
			}},
		{name: "put", stream: blobReads{}, state: blobReads{},
			run: func(store *countedStore, _ LogEntry, _ string) error {
				_, err := NewPutService("repo", ports(store), codecs, layout, mode, Options{}).Put(ctx, "users", "doc", []byte(`{"n":-1}`))
				return err
			}},
		{name: "patch", stream: blobReads{walked: 6}, state: blobReads{entries: 1},
			run: func(store *countedStore, _ LogEntry, _ string) error {
				_, err := NewPatchService("repo", ports(store), codecs, layout, mode, Options{}).Patch(ctx, "users", "doc", []byte(`[{"op":"replace","path":"/n","value":-1}]`))
				return err
			}},
		{name: "delete", stream: blobReads{entries: 1}, state: blobReads{entries: 1},
			run: func(store *countedStore, _ LogEntry, _ string) error {
				_, err := NewDeleteService("repo", ports(store), codecs, layout, mode).Delete(ctx, "users", "doc")
				return err
			}},
		{name: "revert by tx hash", stream: blobReads{walked: 6}, state: blobReads{walked: 6},
			run: func(store *countedStore, third LogEntry, _ string) error {
				_, err := NewRevertService("repo", ports(store), codecs, layout, mode, Options{}).Revert(ctx, "users", "doc", RevertOptions{TxHash: third.TxHash})
				return err
			}},
		{name: "revert by tx id", stream: blobReads{walked: 6}, state: blobReads{walked: 6},
			run: func(store *countedStore, third LogEntry, _ string) error {
				_, err := NewRevertService("repo", ports(store), codecs, layout, mode, Options{}).Revert(ctx, "users", "doc", RevertOptions{TxID: third.TxID})
				return err
			}},
		{name: "first log page", stream: blobReads{walked: 3}, state: blobReads{walked: 3},
			run: func(store *countedStore, _ LogEntry, _ string) error {
				page, err := NewLogService("repo", ports(store), codecs, layout).LogPaginated(ctx, "users", "doc", LogOptions{Limit: 3})
				if err == nil && len(page.Entries) != 3 {
					err = fmt.Errorf("a page of %d entries", len(page.Entries))
				}
				return err
			}},
		{name: "resumed log page", stream: blobReads{walked: 4}, state: blobReads{walked: 4},
			run: func(store *countedStore, _ LogEntry, cursor string) error {
				page, err := NewLogService("repo", ports(store), codecs, layout).LogPaginated(ctx, "users", "doc", LogOptions{Limit: 3, Cursor: cursor})
				if err == nil && len(page.Entries) != 3 {
					err = fmt.Errorf("a page of %d entries", len(page.Entries))
				}
				return err
			}},
	}
	for _, tc := range cases {
		for _, state := range []bool{false, true} {
			want, where := tc.stream, "on the stream alone"
			if state {
				want, where = tc.state, "with a state entry"
			}
			store, third, cursor := seed(t, state)
			if err := tc.run(store, third, cursor); err != nil {
				t.Errorf("%s, %s: %v", tc.name, where, err)
				continue
			}
			got := blobReads{walked: store.WalkVisits, entries: store.entries, loaded: store.loaded}
			t.Logf("%-18s %-20s walked %d, entries %d, loaded %d (full loads %d)", tc.name, where, got.walked, got.entries, got.loaded, store.FullLoads)
			if got != want {
				t.Errorf("%s, %s: read %+v, want %+v (of %d transactions in the stream)", tc.name, where, got, want, before+after+2)
			}
		}
	}
}

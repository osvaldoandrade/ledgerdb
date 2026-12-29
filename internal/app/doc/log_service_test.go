package doc

import (
	"context"
	"errors"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// mapHasher hashes bytes by looking them up in values ("" for bytes it does
// not know), so a test chooses the hash of every fake blob, and with it the
// parent links of its chain.
type mapHasher struct {
	values map[string]string
}

// SumHex returns the hash scripted for data.
func (m mapHasher) SumHex(data []byte) string {
	return m.values[string(data)]
}

// mapDecoder decodes bytes by looking them up in values and fails with
// "missing tx" for bytes it does not know. Together with mapHasher it lets a
// test build a chain of short fake blobs instead of encoded transactions.
type mapDecoder struct {
	values map[string]domain.Transaction
}

// Decode returns the transaction scripted for data.
func (m mapDecoder) Decode(data []byte) (domain.Transaction, error) {
	tx, ok := m.values[string(data)]
	if !ok {
		return domain.Transaction{}, errors.New("missing tx")
	}
	return tx, nil
}

// TestLogRequiresCollection checks that a log with a blank collection fails
// with domain.ErrCollectionRequired.
func TestLogRequiresCollection(t *testing.T) {
	service := NewLogService("repo", Ports{Read: &fakeStore{}}, chain.Codecs{Decoder: mapDecoder{}, Hasher: mapHasher{}}, domain.StreamLayoutFlat)
	_, err := service.Log(context.Background(), " ", "doc")
	if !errors.Is(err, domain.ErrCollectionRequired) {
		t.Fatalf("expected ErrCollectionRequired, got %v", err)
	}
}

// TestLogNotFound checks that the log of a document whose stream has no head
// is domain.ErrDocNotFound.
func TestLogNotFound(t *testing.T) {
	service := NewLogService("repo", Ports{Read: &fakeStore{head: ""}}, chain.Codecs{Decoder: mapDecoder{}, Hasher: mapHasher{}}, domain.StreamLayoutFlat)
	_, err := service.Log(context.Background(), "users", "doc")
	if !errors.Is(err, domain.ErrDocNotFound) {
		t.Fatalf("expected ErrDocNotFound, got %v", err)
	}
}

// TestLogPaginatedRoundTrip checks that paging a chain of five transactions
// two at a time returns every entry once, newest first, with a next cursor
// on each full page and none on the last. The store's walk visits nothing,
// so each page is cut from the full chain.
func TestLogPaginatedRoundTrip(t *testing.T) {
	// Build a chain of 5 txs: hash1 -> hash2 -> hash3 -> hash4 -> hash5 (head).
	txs := []domain.Transaction{
		{TxID: "a", ParentHash: "", Timestamp: 1, Op: domain.TxOpPut},
		{TxID: "b", ParentHash: "hash1", Timestamp: 2, Op: domain.TxOpPatch},
		{TxID: "c", ParentHash: "hash2", Timestamp: 3, Op: domain.TxOpPatch},
		{TxID: "d", ParentHash: "hash3", Timestamp: 4, Op: domain.TxOpPatch},
		{TxID: "e", ParentHash: "hash4", Timestamp: 5, Op: domain.TxOpPatch},
	}
	decoderValues := map[string]domain.Transaction{}
	hasherValues := map[string]string{}
	blobs := make([]chain.TxBlob, len(txs))
	for i, tx := range txs {
		key := "tx" + string(rune('1'+i))
		decoderValues[key] = tx
		hasherValues[key] = "hash" + string(rune('1'+i))
		blobs[i] = chain.TxBlob{Bytes: []byte(key)}
	}
	store := &fakeStore{head: "hash5", txs: blobs}
	service := NewLogService("repo", Ports{Read: store}, chain.Codecs{Decoder: mapDecoder{values: decoderValues}, Hasher: mapHasher{values: hasherValues}}, domain.StreamLayoutFlat)

	// Page 1 of 2 (limit 2, expect 2 entries + next cursor).
	page, err := service.LogPaginated(context.Background(), "users", "doc", LogOptions{Limit: 2})
	if err != nil {
		t.Fatalf("page1: %v", err)
	}
	if len(page.Entries) != 2 {
		t.Fatalf("page1: expected 2 entries, got %d", len(page.Entries))
	}
	if page.Entries[0].TxHash != "hash5" || page.Entries[1].TxHash != "hash4" {
		t.Fatalf("page1: unexpected order: %+v", page.Entries)
	}
	if page.NextCursor == "" {
		t.Fatal("page1: expected next cursor")
	}

	// Page 2.
	page2, err := service.LogPaginated(context.Background(), "users", "doc", LogOptions{Limit: 2, Cursor: page.NextCursor})
	if err != nil {
		t.Fatalf("page2: %v", err)
	}
	if len(page2.Entries) != 2 {
		t.Fatalf("page2: expected 2 entries, got %d", len(page2.Entries))
	}
	if page2.Entries[0].TxHash != "hash3" || page2.Entries[1].TxHash != "hash2" {
		t.Fatalf("page2: unexpected order: %+v", page2.Entries)
	}
	if page2.NextCursor == "" {
		t.Fatal("page2: expected next cursor")
	}

	// Page 3 (last).
	page3, err := service.LogPaginated(context.Background(), "users", "doc", LogOptions{Limit: 2, Cursor: page2.NextCursor})
	if err != nil {
		t.Fatalf("page3: %v", err)
	}
	if len(page3.Entries) != 1 {
		t.Fatalf("page3: expected 1 entry, got %d", len(page3.Entries))
	}
	if page3.Entries[0].TxHash != "hash1" {
		t.Fatalf("page3: unexpected entry: %+v", page3.Entries)
	}
	if page3.NextCursor != "" {
		t.Fatalf("page3: expected empty next cursor, got %q", page3.NextCursor)
	}
}

// TestLogPaginatedRejectsInvalidCursor checks that a cursor that does not
// decode fails with ErrInvalidCursor for a document that exists.
func TestLogPaginatedRejectsInvalidCursor(t *testing.T) {
	tx1 := domain.Transaction{TxID: "a", ParentHash: "", Timestamp: 1, Op: domain.TxOpPut}
	store := &fakeStore{
		head: "hash1",
		txs:  []chain.TxBlob{{Bytes: []byte("tx1")}},
	}
	service := NewLogService("repo", Ports{Read: store},
		chain.Codecs{
			Decoder: mapDecoder{values: map[string]domain.Transaction{"tx1": tx1}},
			Hasher:  mapHasher{values: map[string]string{"tx1": "hash1"}},
		},
		domain.StreamLayoutFlat,
	)

	_, err := service.LogPaginated(context.Background(), "users", "doc", LogOptions{Cursor: "not-a-cursor!"})
	if !errors.Is(err, ErrInvalidCursor) {
		t.Fatalf("expected ErrInvalidCursor, got %v", err)
	}
}

// TestLogOrdersByParentChain checks that the log follows the parent links,
// not the order of the store: the store lists the transactions oldest first
// and the log lists them from the head down.
func TestLogOrdersByParentChain(t *testing.T) {
	tx1 := domain.Transaction{TxID: "a", ParentHash: "", Timestamp: 1, Op: domain.TxOpPut}
	tx2 := domain.Transaction{TxID: "b", ParentHash: "hash1", Timestamp: 2, Op: domain.TxOpPatch}
	tx3 := domain.Transaction{TxID: "c", ParentHash: "hash2", Timestamp: 3, Op: domain.TxOpPut}

	decoder := mapDecoder{
		values: map[string]domain.Transaction{
			"tx1": tx1,
			"tx2": tx2,
			"tx3": tx3,
		},
	}
	hasher := mapHasher{
		values: map[string]string{
			"tx1": "hash1",
			"tx2": "hash2",
			"tx3": "hash3",
		},
	}
	store := &fakeStore{
		head: "hash3",
		txs: []chain.TxBlob{
			{Bytes: []byte("tx1")},
			{Bytes: []byte("tx2")},
			{Bytes: []byte("tx3")},
		},
	}
	service := NewLogService("repo", Ports{Read: store}, chain.Codecs{Decoder: decoder, Hasher: hasher}, domain.StreamLayoutFlat)

	entries, err := service.Log(context.Background(), "users", "doc")
	if err != nil {
		t.Fatalf("Log returned error: %v", err)
	}
	if len(entries) != 3 {
		t.Fatalf("expected 3 entries, got %d", len(entries))
	}
	if entries[0].TxHash != "hash3" || entries[1].TxHash != "hash2" || entries[2].TxHash != "hash1" {
		t.Fatalf("unexpected order: %+v", entries)
	}
}

package dr

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

type fakeLister struct{ streams []string }

func (f fakeLister) ListDocStreams(context.Context, string) ([]string, error) {
	return f.streams, nil
}

type fakeReadStore struct {
	head  map[string]string
	blobs map[string][]doc.TxBlob
}

func (f fakeReadStore) LoadStreamHead(_ context.Context, _, stream string) (string, error) {
	return f.head[stream], nil
}

func (f fakeReadStore) LoadStreamTxs(_ context.Context, _, stream string) ([]doc.TxBlob, error) {
	return f.blobs[stream], nil
}

type fakeDecoder struct {
	byBytes map[string]domain.Transaction
}

func (f fakeDecoder) Decode(b []byte) (domain.Transaction, error) {
	return f.byBytes[string(b)], nil
}

type fakeHasher struct{}

func (fakeHasher) SumHex(b []byte) string { return string(b) }

func TestParseThresholdAcceptsRFC3339(t *testing.T) {
	ts, txID, err := parseThreshold("2026-01-01T00:00:00Z")
	if err != nil {
		t.Fatal(err)
	}
	if txID != "" {
		t.Fatalf("did not expect tx id, got %q", txID)
	}
	if ts == 0 {
		t.Fatalf("expected non-zero timestamp")
	}
}

func TestParseThresholdAcceptsDateOnly(t *testing.T) {
	ts, _, err := parseThreshold("2026-01-01")
	if err != nil {
		t.Fatal(err)
	}
	if ts == 0 {
		t.Fatalf("expected non-zero timestamp")
	}
}

func TestParseThresholdAcceptsUnixNanos(t *testing.T) {
	ts, _, err := parseThreshold("1700000000000000000")
	if err != nil {
		t.Fatal(err)
	}
	if ts != 1700000000000000000 {
		t.Fatalf("expected unix nanos passthrough, got %d", ts)
	}
}

func TestParseThresholdAcceptsULID(t *testing.T) {
	_, txID, err := parseThreshold("01HZX0000000000000000000AB")
	if err != nil {
		t.Fatalf("expected tx id parse, got %v", err)
	}
	if txID == "" {
		t.Fatalf("expected non-empty tx id")
	}
}

func TestParseThresholdRejectsInvalid(t *testing.T) {
	_, _, err := parseThreshold("not-a-real-threshold")
	if !errors.Is(err, ErrInvalidThreshold) {
		t.Fatalf("expected ErrInvalidThreshold, got %v", err)
	}
}

func TestTruncateRequiresConfirmation(t *testing.T) {
	svc := NewTruncateService(fakeLister{}, fakeReadStore{}, fakeDecoder{}, fakeHasher{}, nil, domain.StreamLayoutFlat)
	_, err := svc.Truncate(context.Background(), t.TempDir(), TruncateOptions{Before: "2026-01-01"})
	if !errors.Is(err, ErrTruncateConfirmation) {
		t.Fatalf("expected ErrTruncateConfirmation, got %v", err)
	}
}

func TestTruncateRequiresThreshold(t *testing.T) {
	svc := NewTruncateService(fakeLister{}, fakeReadStore{}, fakeDecoder{}, fakeHasher{}, nil, domain.StreamLayoutFlat)
	_, err := svc.Truncate(context.Background(), t.TempDir(), TruncateOptions{DryRun: true})
	if !errors.Is(err, ErrTruncateThresholdRequired) {
		t.Fatalf("expected ErrTruncateThresholdRequired, got %v", err)
	}
}

func TestParseThresholdReadsIntegersByMagnitude(t *testing.T) {
	const want = int64(1_700_000_000_000_000_000) // 2023-11-14T22:13:20Z
	for _, input := range []string{
		"1700000000",          // seconds
		"1700000000000",       // milliseconds
		"1700000000000000",    // microseconds
		"1700000000000000000", // nanoseconds
	} {
		got, txID, err := parseThreshold(input)
		if err != nil || txID != "" {
			t.Fatalf("%s: unexpected result %d %q %v", input, got, txID, err)
		}
		if got != want {
			t.Fatalf("%s: got %d ns, want %d", input, got, want)
		}
	}

	// Unit boundaries: 1e11 is milliseconds (1973), not seconds.
	if got, _, _ := parseThreshold("100000000000"); got != 100_000_000_000*1_000_000 {
		t.Fatalf("1e11 must be read as milliseconds, got %d", got)
	}
	if got, _, _ := parseThreshold("99999999"); got != 99_999_999*1_000_000_000 {
		t.Fatalf("small values are seconds, got %d", got)
	}
	// Seconds beyond what nanoseconds can represent are rejected.
	if _, _, err := parseThreshold("99999999999"); !errors.Is(err, ErrInvalidThreshold) {
		t.Fatalf("expected out-of-range error, got %v", err)
	}
	for _, input := range []string{"0", "-5"} {
		if _, _, err := parseThreshold(input); !errors.Is(err, ErrInvalidThreshold) {
			t.Fatalf("%s: expected ErrInvalidThreshold, got %v", input, err)
		}
	}
}

func TestParseThresholdAgreesWithDateFormats(t *testing.T) {
	fromDate, _, err := parseThreshold("2023-11-14T22:13:20Z")
	if err != nil {
		t.Fatal(err)
	}
	fromSeconds, _, err := parseThreshold("1700000000")
	if err != nil {
		t.Fatal(err)
	}
	if fromDate != fromSeconds {
		t.Fatalf("RFC3339 %d != unix seconds %d", fromDate, fromSeconds)
	}
}

// twoTxStream is tx1 (put, 2020-09-13) <- tx2 (patch, 2023-11-14).
func twoTxStream(stream string) (fakeReadStore, fakeDecoder) {
	tx1 := domain.Transaction{
		TxID: "01ULIDONE0000000000000000A", Timestamp: 1_600_000_000_000_000_000, Collection: "users",
		DocID: "alice", Op: domain.TxOpPut, Snapshot: []byte(`{"v":1}`),
	}
	tx2 := domain.Transaction{
		TxID: "01ULIDTWO0000000000000000B", Timestamp: 1_700_000_000_000_000_000, Collection: "users",
		DocID: "alice", Op: domain.TxOpMerge, Snapshot: []byte(`{"v":2}`), ParentHash: "tx1",
	}
	store := fakeReadStore{
		head: map[string]string{stream: "tx2"},
		blobs: map[string][]doc.TxBlob{stream: {
			{Path: "tx1", Bytes: []byte("tx1")},
			{Path: "tx2", Bytes: []byte("tx2")},
		}},
	}
	return store, fakeDecoder{byBytes: map[string]domain.Transaction{"tx1": tx1, "tx2": tx2}}
}

func TestTruncatePlansDropForOlderTxs(t *testing.T) {
	const stream = "documents/users/DOC_abc"
	store, decoder := twoTxStream(stream)
	svc := NewTruncateService(fakeLister{streams: []string{stream}}, store, decoder, fakeHasher{}, nil, domain.StreamLayoutFlat)

	// The same instant in seconds, milliseconds and nanoseconds (2022-04-15).
	// Before the magnitude fix, "1650000000" was read as nanoseconds (1970)
	// and the plan silently dropped nothing.
	for _, before := range []string{"1650000000", "1650000000000", "1650000000000000000", "2022-04-15T05:20:00Z"} {
		result, err := svc.Truncate(context.Background(), t.TempDir(), TruncateOptions{Before: before, DryRun: true})
		if err != nil {
			t.Fatalf("%s: truncate: %v", before, err)
		}
		if len(result.Plan.Streams) != 1 {
			t.Fatalf("%s: expected one stream in plan, got %d", before, len(result.Plan.Streams))
		}
		sp := result.Plan.Streams[0]
		if sp.DroppedTx != 1 || sp.KeptTx != 1 {
			t.Fatalf("%s: expected to drop 1 and keep 1, got %+v", before, sp)
		}
		// The kept tx is a MERGE snapshot, so it can be the new base as is.
		if sp.NewBaseHash != "tx2" {
			t.Fatalf("%s: expected the snapshot as new base, got %q", before, sp.NewBaseHash)
		}
	}

	// A threshold (in seconds) older than both txs drops nothing.
	result, err := svc.Truncate(context.Background(), t.TempDir(), TruncateOptions{Before: "1500000000", DryRun: true})
	if err != nil || len(result.Plan.Streams) != 0 {
		t.Fatalf("expected an empty plan, got %+v (%v)", result.Plan, err)
	}
}

func TestTruncateRejectsDuplicateTxContent(t *testing.T) {
	const stream = "documents/users/DOC_abc"
	store, decoder := twoTxStream(stream)
	store.blobs[stream] = append(store.blobs[stream], doc.TxBlob{Path: "copy", Bytes: []byte("tx1")})
	svc := NewTruncateService(fakeLister{streams: []string{stream}}, store, decoder, fakeHasher{}, nil, domain.StreamLayoutFlat)

	_, err := svc.Truncate(context.Background(), t.TempDir(), TruncateOptions{Before: "1650000000", DryRun: true})
	if !errors.Is(err, chain.ErrDuplicateHash) || !strings.Contains(err.Error(), stream) {
		t.Fatalf("expected a duplicate hash error naming the stream, got %v", err)
	}
}

func TestTruncateRejectsBrokenChain(t *testing.T) {
	const stream = "documents/users/DOC_abc"
	store, decoder := twoTxStream(stream)
	store.blobs[stream] = store.blobs[stream][1:] // drop the parent
	svc := NewTruncateService(fakeLister{streams: []string{stream}}, store, decoder, fakeHasher{}, nil, domain.StreamLayoutFlat)

	_, err := svc.Truncate(context.Background(), t.TempDir(), TruncateOptions{Before: "1650000000", DryRun: true})
	if !errors.Is(err, chain.ErrMissingTx) {
		t.Fatalf("expected a missing tx error, got %v", err)
	}
}

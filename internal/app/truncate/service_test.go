package truncate

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// The fakes of the ports and codecs of a truncate below never fail and
// record nothing; no call changes them, so calls may run at once. Like the
// git adapter's, the ports stand for ports bound to the repository of the
// service, so no call names one. The dry runs and the requests refused
// before any port is called never reach an executor, so their services are
// built without one; the test that records a plan brings its own
// (fakeExecutor).

// fakeLister is a chain.StreamLister that lists the scripted streams.
type fakeLister struct{ streams []string }

// ListDocStreams returns the scripted streams.
func (f fakeLister) ListDocStreams(context.Context) ([]string, error) {
	return f.streams, nil
}

// fakeReadStore is a chain.StreamReader over a scripted head and tx files
// per stream.
type fakeReadStore struct {
	head  map[string]string
	blobs map[string][]chain.TxBlob
}

// LoadStreamHead returns the scripted head of stream, "" when it has none.
func (f fakeReadStore) LoadStreamHead(_ context.Context, stream string) (string, error) {
	return f.head[stream], nil
}

// LoadStreamTxs returns the scripted tx files of stream.
func (f fakeReadStore) LoadStreamTxs(_ context.Context, stream string) ([]chain.TxBlob, error) {
	return f.blobs[stream], nil
}

// fakeDecoder is a chain.Decoder that looks the bytes of a tx file up in a
// table.
type fakeDecoder struct {
	byBytes map[string]domain.Transaction
}

// Decode returns the transaction the table holds for b, and the zero
// transaction, without an error, for bytes it does not know.
func (f fakeDecoder) Decode(b []byte) (domain.Transaction, error) {
	return f.byBytes[string(b)], nil
}

// fakeHasher is a chain.Hasher whose hash of a tx file is its content, so a
// parent hash in a test reads as the bytes of the parent ("tx1").
type fakeHasher struct{}

// SumHex returns b as a string.
func (fakeHasher) SumHex(b []byte) string { return string(b) }

// TestParseThresholdAcceptsRFC3339 checks that an RFC 3339 time is read as a
// timestamp, not as a transaction id.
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

// TestParseThresholdAcceptsDateOnly checks that a bare date is accepted as a
// threshold.
func TestParseThresholdAcceptsDateOnly(t *testing.T) {
	ts, _, err := parseThreshold("2026-01-01")
	if err != nil {
		t.Fatal(err)
	}
	if ts == 0 {
		t.Fatalf("expected non-zero timestamp")
	}
}

// TestParseThresholdAcceptsUnixNanos checks that an integer in nanoseconds
// passes through unchanged.
func TestParseThresholdAcceptsUnixNanos(t *testing.T) {
	ts, _, err := parseThreshold("1700000000000000000")
	if err != nil {
		t.Fatal(err)
	}
	if ts != 1700000000000000000 {
		t.Fatalf("expected unix nanos passthrough, got %d", ts)
	}
}

// TestParseThresholdAcceptsULID checks that a ULID is read as a transaction
// id, the other way to name the cut.
func TestParseThresholdAcceptsULID(t *testing.T) {
	_, txID, err := parseThreshold("01HZX0000000000000000000AB")
	if err != nil {
		t.Fatalf("expected tx id parse, got %v", err)
	}
	if txID == "" {
		t.Fatalf("expected non-empty tx id")
	}
}

// TestParseThresholdRejectsInvalid checks that text of none of the accepted
// forms is ErrInvalidThreshold, which the CLI reports as a usage error.
func TestParseThresholdRejectsInvalid(t *testing.T) {
	_, _, err := parseThreshold("not-a-real-threshold")
	if !errors.Is(err, ErrInvalidThreshold) {
		t.Fatalf("expected ErrInvalidThreshold, got %v", err)
	}
}

// TestTruncateRequiresConfirmation checks that a truncate that is neither a
// dry run nor confirmed fails with ErrTruncateConfirmation: recording a plan
// and safety branches must be asked for explicitly.
func TestTruncateRequiresConfirmation(t *testing.T) {
	svc := NewService(t.TempDir(), Ports{Streams: fakeLister{}, Read: fakeReadStore{}}, chain.Codecs{Decoder: fakeDecoder{}, Hasher: fakeHasher{}})
	_, err := svc.Truncate(context.Background(), TruncateOptions{Before: "2026-01-01"})
	if !errors.Is(err, ErrTruncateConfirmation) {
		t.Fatalf("expected ErrTruncateConfirmation, got %v", err)
	}
}

// TestTruncateRequiresThreshold checks that a truncate without a threshold
// fails with ErrTruncateThresholdRequired, even as a dry run.
func TestTruncateRequiresThreshold(t *testing.T) {
	svc := NewService(t.TempDir(), Ports{Streams: fakeLister{}, Read: fakeReadStore{}}, chain.Codecs{Decoder: fakeDecoder{}, Hasher: fakeHasher{}})
	_, err := svc.Truncate(context.Background(), TruncateOptions{DryRun: true})
	if !errors.Is(err, ErrTruncateThresholdRequired) {
		t.Fatalf("expected ErrTruncateThresholdRequired, got %v", err)
	}
}

// panicLister is a chain.StreamLister that must not be reached: a check
// that fails before the listing ends the call first.
type panicLister struct{}

// ListDocStreams panics: the test that installs it expects no listing.
func (panicLister) ListDocStreams(context.Context) ([]string, error) {
	panic("the streams were listed although a check failed")
}

// TestTruncateChecksOptionsBeforeTheRepositoryPath checks the order of the
// errors of a request that cannot start, which the CLI reports one at a
// time: a missing threshold, then the missing confirmation, then a blank
// repository path, ErrRepoPathRequired itself, each before any port is
// called and with a zero result. A service bound to a blank path must fail
// instead of planning on the working directory.
func TestTruncateChecksOptionsBeforeTheRepositoryPath(t *testing.T) {
	cases := []struct {
		repoPath string
		opts     TruncateOptions
		want     error
	}{
		{"", TruncateOptions{}, ErrTruncateThresholdRequired},
		{" \t", TruncateOptions{Before: "2026-01-01"}, ErrTruncateConfirmation},
		{"", TruncateOptions{Before: "2026-01-01", DryRun: true}, domain.ErrRepoPathRequired},
		{" \t", TruncateOptions{Before: "2026-01-01", Yes: true}, domain.ErrRepoPathRequired},
	}
	for _, tc := range cases {
		svc := NewService(tc.repoPath, Ports{Streams: panicLister{}, Read: fakeReadStore{}}, chain.Codecs{Decoder: fakeDecoder{}, Hasher: fakeHasher{}})
		result, err := svc.Truncate(context.Background(), tc.opts)
		if err != tc.want || !reflect.DeepEqual(result, TruncateResult{}) {
			t.Fatalf("repo %q, %+v: result %+v, err %v; want a zero result and %v", tc.repoPath, tc.opts, result, err, tc.want)
		}
	}
}

// TestParseThresholdReadsIntegersByMagnitude checks that an integer Unix
// time is read in the unit its magnitude tells (seconds, milliseconds,
// microseconds, nanoseconds), at the unit boundaries too, and that seconds
// that overflow nanoseconds, zero and negative values are refused. Reading
// seconds as nanoseconds would put the cut in 1970 and drop nothing.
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

// TestParseThresholdAgreesWithDateFormats checks that an RFC 3339 time and
// the same instant in Unix seconds give the same threshold.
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

// twoTxStream is tx1 (put, 2020-09-13) <- tx2 (merge, 2023-11-14), with tx2
// at HEAD: a store and a decoder that serve the stream at path stream. Each
// call builds new maps, so a test may change the store's tx files.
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
		blobs: map[string][]chain.TxBlob{stream: {
			{Path: "tx1", Bytes: []byte("tx1")},
			{Path: "tx2", Bytes: []byte("tx2")},
		}},
	}
	return store, fakeDecoder{byBytes: map[string]domain.Transaction{"tx1": tx1, "tx2": tx2}}
}

// TestTruncatePlansDropForOlderTxs checks the dry-run plan of a two-tx
// stream: a threshold between the txs, given in seconds, milliseconds,
// nanoseconds or RFC 3339, drops the older tx and names the kept snapshot as
// the new base, and a threshold older than both plans nothing.
func TestTruncatePlansDropForOlderTxs(t *testing.T) {
	const stream = "documents/users/DOC_abc"
	store, decoder := twoTxStream(stream)
	svc := NewService(t.TempDir(), Ports{Streams: fakeLister{streams: []string{stream}}, Read: store}, chain.Codecs{Decoder: decoder, Hasher: fakeHasher{}})

	// The same instant in seconds, milliseconds and nanoseconds (2022-04-15).
	// Before the magnitude fix, "1650000000" was read as nanoseconds (1970)
	// and the plan silently dropped nothing.
	for _, before := range []string{"1650000000", "1650000000000", "1650000000000000000", "2022-04-15T05:20:00Z"} {
		result, err := svc.Truncate(context.Background(), TruncateOptions{Before: before, DryRun: true})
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
	result, err := svc.Truncate(context.Background(), TruncateOptions{Before: "1500000000", DryRun: true})
	if err != nil || len(result.Plan.Streams) != 0 {
		t.Fatalf("expected an empty plan, got %+v (%v)", result.Plan, err)
	}
}

// TestTruncateRejectsDuplicateTxContent checks that two tx files with one
// content fail the plan with chain.ErrDuplicateHash naming the stream,
// instead of a plan built on an ambiguous chain.
func TestTruncateRejectsDuplicateTxContent(t *testing.T) {
	const stream = "documents/users/DOC_abc"
	store, decoder := twoTxStream(stream)
	store.blobs[stream] = append(store.blobs[stream], chain.TxBlob{Path: "copy", Bytes: []byte("tx1")})
	svc := NewService(t.TempDir(), Ports{Streams: fakeLister{streams: []string{stream}}, Read: store}, chain.Codecs{Decoder: decoder, Hasher: fakeHasher{}})

	_, err := svc.Truncate(context.Background(), TruncateOptions{Before: "1650000000", DryRun: true})
	if !errors.Is(err, chain.ErrDuplicateHash) || !strings.Contains(err.Error(), stream) {
		t.Fatalf("expected a duplicate hash error naming the stream, got %v", err)
	}
}

// TestTruncateRejectsBrokenChain checks that a stream whose head tx names a
// parent the stream does not hold fails the plan with chain.ErrMissingTx.
func TestTruncateRejectsBrokenChain(t *testing.T) {
	const stream = "documents/users/DOC_abc"
	store, decoder := twoTxStream(stream)
	store.blobs[stream] = store.blobs[stream][1:] // drop the parent
	svc := NewService(t.TempDir(), Ports{Streams: fakeLister{streams: []string{stream}}, Read: store}, chain.Codecs{Decoder: decoder, Hasher: fakeHasher{}})

	_, err := svc.Truncate(context.Background(), TruncateOptions{Before: "1650000000", DryRun: true})
	if !errors.Is(err, chain.ErrMissingTx) {
		t.Fatalf("expected a missing tx error, got %v", err)
	}
}

// fakeExecutor is an Executor that names a scripted head of main and
// records, in order, what the service asks of it and of the lister it wraps:
// "head", "list" and "record <base>", with the plan it was handed.
type fakeExecutor struct {
	fakeLister
	head  string
	fail  error
	calls []string
	plan  TruncatePlan
}

// ListDocStreams records the call and lists the scripted streams.
func (f *fakeExecutor) ListDocStreams(ctx context.Context) ([]string, error) {
	f.calls = append(f.calls, "list")
	return f.fakeLister.ListDocStreams(ctx)
}

// MainHead records the call and returns the scripted head.
func (f *fakeExecutor) MainHead(context.Context) (string, error) {
	f.calls = append(f.calls, "head")
	return f.head, nil
}

// Truncate records the call, the base and the plan, and fails as scripted.
func (f *fakeExecutor) Truncate(_ context.Context, plan TruncatePlan, base string) (TruncateExecution, error) {
	f.calls = append(f.calls, "record "+base)
	f.plan = plan
	return TruncateExecution{BackupBranch: "backup", NewBranch: "plan", PlanCommit: "commit"}, f.fail
}

// TestTruncateBindsThePlanToTheCommitItReads checks the order in which a
// truncate that records its plan talks to its ports: it asks the executor
// for the head of main before it lists the first stream, and hands that
// commit back with the plan, so that the executor can refuse a plan main
// moved under. The plan itself is what a dry run computes, and a dry run
// asks the executor nothing. When the executor refuses, its error comes
// back as it is, with the plan and no execution.
func TestTruncateBindsThePlanToTheCommitItReads(t *testing.T) {
	stream := "documents/users/DOC_a"
	read := fakeReadStore{
		head: map[string]string{stream: "tx2"},
		blobs: map[string][]chain.TxBlob{stream: {
			{Path: stream + "/tx/1_put.txpb", Bytes: []byte("tx1")},
			{Path: stream + "/tx/2_put.txpb", Bytes: []byte("tx2")},
		}},
	}
	codecs := chain.Codecs{Hasher: fakeHasher{}, Decoder: fakeDecoder{byBytes: map[string]domain.Transaction{
		"tx1": {TxID: "t1", Timestamp: 1_000_000_000_000_000_000, Op: domain.TxOpPut},
		"tx2": {TxID: "t2", Timestamp: 2_000_000_000_000_000_000, Op: domain.TxOpPut, ParentHash: "tx1"},
	}}}
	wantPlan := TruncatePlan{
		ThresholdTimestamp: 1_500_000_000_000_000_000,
		Streams:            []TruncateStreamPlan{{StreamPath: stream, KeptTx: 1, DroppedTx: 1, NewBaseHash: "tx2"}},
	}
	service := func(exec *fakeExecutor) *Service {
		exec.fakeLister = fakeLister{streams: []string{stream}}
		return NewService(t.TempDir(), Ports{Streams: exec, Read: read, Executor: exec}, codecs)
	}

	exec := &fakeExecutor{head: "c0ffee"}
	result, err := service(exec).Truncate(context.Background(), TruncateOptions{Before: "1500000000", Yes: true})
	if err != nil || result.Execution == nil || result.Execution.PlanCommit != "commit" || result.DryRun {
		t.Fatalf("Truncate = %+v, %v", result, err)
	}
	if got := strings.Join(exec.calls, ", "); got != "head, list, record c0ffee" {
		t.Fatalf("the service asked %q; want the head of main first, then the streams, then the plan recorded on that head", got)
	}
	if !reflect.DeepEqual(exec.plan, wantPlan) || !reflect.DeepEqual(result.Plan, wantPlan) {
		t.Fatalf("the plan recorded is %+v and the one returned %+v; want %+v", exec.plan, result.Plan, wantPlan)
	}

	dry := &fakeExecutor{head: "c0ffee"}
	result, err = service(dry).Truncate(context.Background(), TruncateOptions{Before: "1500000000", DryRun: true})
	if err != nil || result.Execution != nil || !result.DryRun || !reflect.DeepEqual(result.Plan, wantPlan) {
		t.Fatalf("dry run = %+v, %v", result, err)
	}
	if got := strings.Join(dry.calls, ", "); got != "list" {
		t.Fatalf("a dry run asked %q; want the streams only", got)
	}

	moved := &fakeExecutor{head: "c0ffee", fail: fmt.Errorf("%w: refs/heads/main is at decaf, expected c0ffee", domain.ErrRefChanged)}
	result, err = service(moved).Truncate(context.Background(), TruncateOptions{Before: "1500000000", Yes: true})
	if !errors.Is(err, domain.ErrRefChanged) || err != moved.fail || result.Execution != nil || !reflect.DeepEqual(result.Plan, wantPlan) {
		t.Fatalf("a plan the executor refuses = %+v, %v; want its error, the plan and no execution", result, err)
	}

	// A threshold that does not parse is refused before the executor is
	// asked anything.
	early := &fakeExecutor{}
	if _, err := service(early).Truncate(context.Background(), TruncateOptions{Before: "not-a-threshold", Yes: true}); !errors.Is(err, ErrInvalidThreshold) || len(early.calls) != 0 {
		t.Fatalf("an invalid threshold: %v after the calls %v", err, early.calls)
	}
}

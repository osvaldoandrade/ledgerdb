package truncate

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
)

// The fakes of the ports and codecs of a truncate below fail only when a
// test scripts an error and record nothing; no call changes them, so calls
// may run at once. Like the git adapter's, the ports stand for ports bound
// to the repository of the service, so no call names one. The dry runs and
// the requests refused before any port is called never reach an executor,
// so their services are built without one; the tests that record a plan
// bring their own (fakeExecutor).

// fakeLister is a chain.StreamLister that lists the scripted streams, or
// fails with err when it is set.
type fakeLister struct {
	streams []string
	err     error
}

// ListDocStreams returns the scripted streams and error.
func (f fakeLister) ListDocStreams(context.Context) ([]string, error) {
	return f.streams, f.err
}

// fakeReadStore is a chain.StreamReader over a scripted head and tx files
// per stream; headErr and txsErr, when set, fail the read of every head and
// of every stream's tx files.
type fakeReadStore struct {
	head    map[string]string
	blobs   map[string][]chain.TxBlob
	headErr error
	txsErr  error
}

// LoadStreamHead returns the scripted head of stream, "" when it has none,
// or headErr.
func (f fakeReadStore) LoadStreamHead(_ context.Context, stream string) (string, int64, error) {
	return f.head[stream], 0, f.headErr
}

// LoadStreamTxs returns the scripted tx files of stream, or txsErr.
func (f fakeReadStore) LoadStreamTxs(_ context.Context, stream string) ([]chain.TxBlob, error) {
	return f.blobs[stream], f.txsErr
}

// hashOf returns the content hash of blob, the bytes of a fake tx file: a
// parent hash in a test reads as the hash of the bytes of the parent
// ("tx1"), and the decoder, fakes.MapDecoder, is keyed by the same bytes.
func hashOf(blob string) string { return domain.TxHash([]byte(blob)) }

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
	svc := NewService(t.TempDir(), Ports{Streams: fakeLister{}, Read: fakeReadStore{}}, fakes.MapDecoder{})
	_, err := svc.Truncate(context.Background(), TruncateOptions{Before: "2026-01-01"})
	if !errors.Is(err, ErrTruncateConfirmation) {
		t.Fatalf("expected ErrTruncateConfirmation, got %v", err)
	}
}

// TestTruncateRequiresThreshold checks that a truncate without a threshold
// fails with ErrTruncateThresholdRequired, even as a dry run.
func TestTruncateRequiresThreshold(t *testing.T) {
	svc := NewService(t.TempDir(), Ports{Streams: fakeLister{}, Read: fakeReadStore{}}, fakes.MapDecoder{})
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
		svc := NewService(tc.repoPath, Ports{Streams: panicLister{}, Read: fakeReadStore{}}, fakes.MapDecoder{})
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

// TestParseThresholdRefusesADateItsNanosecondsCannotHold checks the dates
// at both ends of what a threshold in Unix nanoseconds holds (from
// 1677-09-21T00:12:43.145224192Z to 2262-04-11T23:47:16.854775807Z): the
// last instant on each side is read exactly, and the first one past it is
// refused as an invalid threshold, in every layout, as an integer Unix time
// after 2262 already was. A date out of range once wrapped around: a
// truncate before 3000-01-01, which keeps nothing but the heads, was
// planned as one before 1830, which drops nothing.
func TestParseThresholdRefusesADateItsNanosecondsCannotHold(t *testing.T) {
	for input, want := range map[string]int64{
		"2262-04-11T23:47:16.854775807Z": math.MaxInt64,
		"1677-09-21T00:12:43.145224192Z": math.MinInt64,
		"2262-04-11":                     time.Date(2262, 4, 11, 0, 0, 0, 0, time.UTC).UnixNano(),
		"1677-09-22":                     time.Date(1677, 9, 22, 0, 0, 0, 0, time.UTC).UnixNano(),
		"2262-04-12T01:47:16+02:00":      time.Date(2262, 4, 11, 23, 47, 16, 0, time.UTC).UnixNano(),
	} {
		if got, txID, err := parseThreshold(input); err != nil || txID != "" || got != want {
			t.Errorf("%s: %d, %q, %v; want %d", input, got, txID, err, want)
		}
	}
	for input, when := range map[string]string{
		"3000-01-01":                     "after year 2262",
		"2262-04-12":                     "after year 2262",
		"2262-04-11T23:47:16.854775808Z": "after year 2262",
		"2262-04-11T23:47:17Z":           "after year 2262",
		"9999-12-31T23:59:59Z":           "after year 2262",
		"1677-09-21":                     "before year 1678",
		"1677-09-21T00:12:43.145224191Z": "before year 1678",
		"1677-09-21T00:12:43Z":           "before year 1678",
		"0001-01-01":                     "before year 1678",
	} {
		got, txID, err := parseThreshold(input)
		if want := fmt.Sprintf("invalid truncate threshold: %q is out of range (%s)", input, when); !errors.Is(err, ErrInvalidThreshold) || err.Error() != want || got != 0 || txID != "" {
			t.Errorf("%s: %d, %q, %v; want %q", input, got, txID, err, want)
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
func twoTxStream(stream string) (fakeReadStore, fakes.MapDecoder) {
	tx1 := domain.Transaction{
		TxID: "01ULIDONE0000000000000000A", Timestamp: 1_600_000_000_000_000_000, Collection: "users",
		DocID: "alice", Op: domain.TxOpPut, Snapshot: []byte(`{"v":1}`),
	}
	tx2 := domain.Transaction{
		TxID: "01ULIDTWO0000000000000000B", Timestamp: 1_700_000_000_000_000_000, Collection: "users",
		DocID: "alice", Op: domain.TxOpMerge, Snapshot: []byte(`{"v":2}`), ParentHash: hashOf("tx1"),
	}
	store := fakeReadStore{
		head: map[string]string{stream: hashOf("tx2")},
		blobs: map[string][]chain.TxBlob{stream: {
			{Path: "tx1", Bytes: []byte("tx1")},
			{Path: "tx2", Bytes: []byte("tx2")},
		}},
	}
	return store, fakes.MapDecoder{Txs: map[string]domain.Transaction{"tx1": tx1, "tx2": tx2}}
}

// TestTruncatePlansDropForOlderTxs checks the dry-run plan of a two-tx
// stream: a threshold between the txs, given in seconds, milliseconds,
// nanoseconds or RFC 3339, drops the older tx and names the kept snapshot as
// the new base, and a threshold older than both plans nothing.
func TestTruncatePlansDropForOlderTxs(t *testing.T) {
	const stream = "documents/users/DOC_abc"
	store, decoder := twoTxStream(stream)
	svc := NewService(t.TempDir(), Ports{Streams: fakeLister{streams: []string{stream}}, Read: store}, decoder)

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
		if sp.NewBaseHash != hashOf("tx2") {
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
	svc := NewService(t.TempDir(), Ports{Streams: fakeLister{streams: []string{stream}}, Read: store}, decoder)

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
	svc := NewService(t.TempDir(), Ports{Streams: fakeLister{streams: []string{stream}}, Read: store}, decoder)

	_, err := svc.Truncate(context.Background(), TruncateOptions{Before: "1650000000", DryRun: true})
	if !errors.Is(err, chain.ErrMissingTx) {
		t.Fatalf("expected a missing tx error, got %v", err)
	}
}

// fakeExecutor is an Executor that names a scripted head of main, or fails
// to with headErr, and records, in order, what the service asks of it and of
// the lister it wraps: "head", "list" and "record <base>", with the plan it
// was handed.
type fakeExecutor struct {
	fakeLister
	head    string
	headErr error
	fail    error
	calls   []string
	plan    TruncatePlan
}

// ListDocStreams records the call and lists the scripted streams.
func (f *fakeExecutor) ListDocStreams(ctx context.Context) ([]string, error) {
	f.calls = append(f.calls, "list")
	return f.fakeLister.ListDocStreams(ctx)
}

// MainHead records the call and returns the scripted head and error.
func (f *fakeExecutor) MainHead(context.Context) (string, error) {
	f.calls = append(f.calls, "head")
	return f.head, f.headErr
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
		head: map[string]string{stream: hashOf("tx2")},
		blobs: map[string][]chain.TxBlob{stream: {
			{Path: stream + "/tx/1_put.txpb", Bytes: []byte("tx1")},
			{Path: stream + "/tx/2_put.txpb", Bytes: []byte("tx2")},
		}},
	}
	codecs := chain.Codecs{Decoder: fakes.MapDecoder{Txs: map[string]domain.Transaction{
		"tx1": {TxID: "t1", Timestamp: 1_000_000_000_000_000_000, Op: domain.TxOpPut},
		"tx2": {TxID: "t2", Timestamp: 2_000_000_000_000_000_000, Op: domain.TxOpPut, ParentHash: hashOf("tx1")},
	}}}
	wantPlan := TruncatePlan{
		ThresholdTimestamp: 1_500_000_000_000_000_000,
		Streams:            []TruncateStreamPlan{{StreamPath: stream, KeptTx: 1, DroppedTx: 1, NewBaseHash: hashOf("tx2")}},
	}
	service := func(exec *fakeExecutor) *Service {
		exec.fakeLister = fakeLister{streams: []string{stream}}
		return NewService(t.TempDir(), Ports{Streams: exec, Read: read, Executor: exec}, codecs.Decoder)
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

	// A plan that is recorded while the flush that makes the record durable
	// fails comes back with its execution beside the error: the branches
	// exist, and the caller must be able to name them. It used to come back
	// without.
	unknown := fmt.Errorf("update plan ref: %w: flush refs/heads: device error", domain.ErrDurabilityUnknown)
	flushed := &fakeExecutor{head: "c0ffee", fail: unknown}
	result, err = service(flushed).Truncate(context.Background(), TruncateOptions{Before: "1500000000", Yes: true})
	if err != unknown || result.Execution == nil || result.Execution.PlanCommit != "commit" || !reflect.DeepEqual(result.Plan, wantPlan) {
		t.Fatalf("a plan recorded with unknown durability = %+v, %v; want the error, the plan and where it was recorded", result, err)
	}

	// A threshold that does not parse is refused before the executor is
	// asked anything.
	early := &fakeExecutor{}
	if _, err := service(early).Truncate(context.Background(), TruncateOptions{Before: "not-a-threshold", Yes: true}); !errors.Is(err, ErrInvalidThreshold) || len(early.calls) != 0 {
		t.Fatalf("an invalid threshold: %v after the calls %v", err, early.calls)
	}
}

// TestTruncatePassesOnTheErrorsOfItsPorts checks that a plan stops at the
// first port that fails and returns that port's error as it is, with a zero
// result: the head of main the executor cannot name (before any stream is
// listed), the listing, the head of a stream and its transactions. The CLI
// classifies these errors by what they match, so the service must not wrap
// them into something else, and must not record a plan it could not finish.
func TestTruncatePassesOnTheErrorsOfItsPorts(t *testing.T) {
	const stream = "documents/users/DOC_abc"
	boom := errors.New("object store unavailable")
	store, decoder := twoTxStream(stream)
	cases := []struct {
		name      string
		exec      fakeExecutor
		read      func(fakeReadStore) fakeReadStore
		wantCalls string
	}{
		{"the head of main cannot be named", fakeExecutor{headErr: boom}, nil, "head"},
		{"the streams cannot be listed", fakeExecutor{head: "c0ffee", fakeLister: fakeLister{err: boom}}, nil, "head, list"},
		{"the head of a stream cannot be read", fakeExecutor{head: "c0ffee", fakeLister: fakeLister{streams: []string{stream}}},
			func(r fakeReadStore) fakeReadStore { r.headErr = boom; return r }, "head, list"},
		{"the transactions of a stream cannot be read", fakeExecutor{head: "c0ffee", fakeLister: fakeLister{streams: []string{stream}}},
			func(r fakeReadStore) fakeReadStore { r.txsErr = boom; return r }, "head, list"},
	}
	for _, tc := range cases {
		read := store
		if tc.read != nil {
			read = tc.read(store)
		}
		exec := tc.exec
		svc := NewService(t.TempDir(), Ports{Streams: &exec, Read: read, Executor: &exec}, decoder)
		result, err := svc.Truncate(context.Background(), TruncateOptions{Before: "1650000000", Yes: true})
		if err != boom || !reflect.DeepEqual(result, TruncateResult{}) {
			t.Errorf("%s: result %+v, err %v; want a zero result and the port's error itself", tc.name, result, err)
		}
		if got := strings.Join(exec.calls, ", "); got != tc.wantCalls {
			t.Errorf("%s: the service asked %q, want %q and no plan recorded", tc.name, got, tc.wantCalls)
		}
	}
}

// cancellingStore is a fakeReadStore whose read of the head of stream `at`
// ends the context of the truncate, through cancel, and that counts the
// heads it was asked for: a cancellation that arrives while a plan is built.
// One truncate owns it; reads counts without a lock, as the service plans
// its streams one at a time.
type cancellingStore struct {
	fakeReadStore
	at     string
	cancel context.CancelFunc
	reads  *int
}

// LoadStreamHead counts the read, cancels when stream is `at`, and answers
// as fakeReadStore.
func (c cancellingStore) LoadStreamHead(ctx context.Context, stream string) (string, int64, error) {
	*c.reads++
	if stream == c.at {
		c.cancel()
	}
	return c.fakeReadStore.LoadStreamHead(ctx, stream)
}

// TestTruncateStopsBetweenStreamsWhenItsContextEnds checks that a truncate
// whose context ends while it plans stops before the next stream, with the
// context's own error and a zero result, and records nothing: the stream it
// was reading is planned to its end, the two after it are never read, and
// the executor is not handed a plan that covers part of the repository.
func TestTruncateStopsBetweenStreamsWhenItsContextEnds(t *testing.T) {
	streams := []string{"documents/users/DOC_a", "documents/users/DOC_b", "documents/users/DOC_c"}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store, decoder := twoTxStream(streams[0])
	reads := 0
	exec := &fakeExecutor{head: "c0ffee", fakeLister: fakeLister{streams: streams}}
	svc := NewService(t.TempDir(), Ports{Streams: exec, Read: cancellingStore{fakeReadStore: store, at: streams[0], cancel: cancel, reads: &reads}, Executor: exec}, decoder)

	result, err := svc.Truncate(ctx, TruncateOptions{Before: "1650000000", Yes: true})
	if err != context.Canceled || !reflect.DeepEqual(result, TruncateResult{}) {
		t.Fatalf("result %+v, err %v; want a zero result and context.Canceled itself", result, err)
	}
	if reads != 1 {
		t.Fatalf("%d stream(s) read after the cancellation on the first, want none", reads-1)
	}
	if got := strings.Join(exec.calls, ", "); got != "head, list" {
		t.Fatalf("the service asked %q, want no plan recorded", got)
	}
}

// TestTruncatePlansOneCollectionInPathOrder checks the collection filter and
// the order of a plan: with a collection (blanks around it ignored) only the
// streams below documents/<collection>/ are planned, in either layout, and a
// collection whose name starts another's takes none of its streams; without
// one every stream is planned. The plan lists the streams by path, whatever
// order the store lists them in, and a stream that has no HEAD drops
// nothing: it is not read further and stays out of the plan. A collection
// name that is no collection name is ErrInvalidThreshold ("invalid collection
// name"), as it always has been.
func TestTruncatePlansOneCollectionInPathOrder(t *testing.T) {
	const (
		flat    = "documents/users/DOC_b"
		sharded = "documents/users/ab/cd/DOC_a"
		other   = "documents/users2/DOC_c"
		empty   = "documents/users/DOC_empty"
	)
	store := fakeReadStore{head: map[string]string{}, blobs: map[string][]chain.TxBlob{}}
	var decoder fakes.MapDecoder
	for _, stream := range []string{flat, sharded, other} {
		one, table := twoTxStream(stream)
		store.head[stream], store.blobs[stream], decoder = one.head[stream], one.blobs[stream], table
	}
	// A stream without HEAD: reading its transactions would fail the plan.
	store.blobs[empty] = []chain.TxBlob{{Path: "tx9", Bytes: []byte("tx9")}}
	lister := fakeLister{streams: []string{other, sharded, empty, flat}}
	svc := NewService(t.TempDir(), Ports{Streams: lister, Read: store}, decoder)

	for _, tc := range []struct {
		collection string
		want       []string
	}{
		{"", []string{flat, sharded, other}},
		{" users\t", []string{flat, sharded}},
		{"users2", []string{other}},
		{"user", nil},
		{"orders", nil},
	} {
		result, err := svc.Truncate(context.Background(), TruncateOptions{Before: "1650000000", Collection: tc.collection, DryRun: true})
		if err != nil {
			t.Fatalf("collection %q: %v", tc.collection, err)
		}
		var got []string
		for _, plan := range result.Plan.Streams {
			if plan.DroppedTx != 1 || plan.KeptTx != 1 {
				t.Errorf("collection %q: %s drops %d and keeps %d, want 1 and 1", tc.collection, plan.StreamPath, plan.DroppedTx, plan.KeptTx)
			}
			got = append(got, plan.StreamPath)
		}
		if !reflect.DeepEqual(got, tc.want) || result.Plan.Collection != strings.TrimSpace(tc.collection) {
			t.Errorf("collection %q: planned %q for collection %q, want %q", tc.collection, got, result.Plan.Collection, tc.want)
		}
	}

	for _, name := range []string{"a/b", "..", "tab\tinside"} {
		result, err := svc.Truncate(context.Background(), TruncateOptions{Before: "1650000000", Collection: name, DryRun: true})
		if !errors.Is(err, ErrInvalidThreshold) || err.Error() != "invalid truncate threshold: invalid collection name" || !reflect.DeepEqual(result, TruncateResult{}) {
			t.Errorf("collection %q: result %+v, err %v; want a zero result and ErrInvalidThreshold naming the collection", name, result, err)
		}
	}
}

// TestTruncateByTransactionID checks the other way to name the cut: a
// transaction id keeps the transactions whose id is not before it (ULIDs
// sort by their time) and the plan carries the id and no timestamp. An id
// at the root of a stream drops nothing; text of 26 characters that is not
// made of digits and upper-case letters is no id, and a blank threshold is
// ErrTruncateThresholdRequired, not an invalid one.
func TestTruncateByTransactionID(t *testing.T) {
	const stream = "documents/users/DOC_abc"
	store, decoder := twoTxStream(stream)
	svc := NewService(t.TempDir(), Ports{Streams: fakeLister{streams: []string{stream}}, Read: store}, decoder)

	const second = "01ULIDTWO0000000000000000B" // the id of the head of twoTxStream
	result, err := svc.Truncate(context.Background(), TruncateOptions{Before: second, DryRun: true})
	want := TruncatePlan{ThresholdTxID: second, Streams: []TruncateStreamPlan{{StreamPath: stream, KeptTx: 1, DroppedTx: 1, NewBaseHash: hashOf("tx2")}}}
	if err != nil || !reflect.DeepEqual(result.Plan, want) {
		t.Fatalf("plan %+v, err %v; want %+v", result.Plan, err, want)
	}
	result, err = svc.Truncate(context.Background(), TruncateOptions{Before: "01ULIDONE0000000000000000A", DryRun: true})
	if err != nil || len(result.Plan.Streams) != 0 || result.Plan.ThresholdTimestamp != 0 {
		t.Fatalf("an id at the root: plan %+v, err %v; want nothing dropped", result.Plan, err)
	}

	if _, _, err := parseThreshold("01ulidtwo0000000000000000b"); !errors.Is(err, ErrInvalidThreshold) {
		t.Fatalf("26 lower-case characters: %v, want ErrInvalidThreshold", err)
	}
	if _, _, err := parseThreshold(" \t"); err != ErrTruncateThresholdRequired {
		t.Fatalf("a blank threshold: %v, want ErrTruncateThresholdRequired", err)
	}
}

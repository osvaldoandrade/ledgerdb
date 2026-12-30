package remote

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
)

// The fakes of the tests of this package: a scripted repository, a scripted
// integration, and codecs whose bytes a test can read. None of them touches
// git, so the tests state the policy of a sync and nothing else.

// fakeRepo is a Repository that answers from a script and logs its calls.
//
// Invariants: fetches, integrations and pushes are consumed one per call,
// the last entry answering every further call; log holds one line per call,
// in order.
// Concurrency: not safe for concurrent use; one test owns it.
type fakeRepo struct {
	main       string // MainHead
	mainErr    error
	tracked    string // TrackedMain
	trackedErr error
	fetchErr   error // Fetch

	fetches      []fakeFetch        // FetchMain, one per pass
	integrations []*fakeIntegration // Integrate, one per pass
	integrateErr error              // Integrate fails before fn runs
	pushes       []fakePush         // PushMain, one per call

	log []string
}

// fakeFetch is one answer of FetchMain.
type fakeFetch struct {
	fetched Fetched
	err     error
}

// fakePush is one answer of PushMain.
type fakePush struct {
	pushed Pushed
	err    error
}

// next returns the i-th entry of script and advances i, the last entry
// answering every call past the end; the zero value for an empty script.
func next[T any](script []T, i *int) T {
	var zero T
	if len(script) == 0 {
		return zero
	}
	at := min(*i, len(script)-1)
	*i++
	return script[at]
}

// calls counts the lines of the log that start with prefix.
func (r *fakeRepo) calls(prefix string) int {
	n := 0
	for _, line := range r.log {
		if strings.HasPrefix(line, prefix) {
			n++
		}
	}
	return n
}

// MainHead returns the scripted local main.
func (r *fakeRepo) MainHead(context.Context) (string, error) {
	r.log = append(r.log, "main")
	return r.main, r.mainErr
}

// TrackedMain returns the scripted tracking ref.
func (r *fakeRepo) TrackedMain(context.Context) (string, error) {
	r.log = append(r.log, "tracked")
	return r.tracked, r.trackedErr
}

// Fetch fails with fetchErr, or does nothing.
func (r *fakeRepo) Fetch(context.Context) error {
	r.log = append(r.log, "fetch")
	return r.fetchErr
}

// FetchMain returns the answer the script holds for this pass.
func (r *fakeRepo) FetchMain(context.Context) (Fetched, error) {
	n := r.calls("fetch-main")
	r.log = append(r.log, "fetch-main")
	step := next(r.fetches, &n)
	return step.fetched, step.err
}

// Integrate runs fn on a copy of the integration the script holds for this
// pass, unless integrateErr fails it first.
func (r *fakeRepo) Integrate(_ context.Context, fetched Fetched, fn func(Integration) error) error {
	n := r.calls("integrate")
	r.log = append(r.log, "integrate "+fetched.Tip)
	if r.integrateErr != nil {
		return r.integrateErr
	}
	// A copy of its own: the script stays as the table wrote it, so the
	// sub-tests that share a table entry can run side by side.
	in := *next(r.integrations, &n)
	return fn(&in)
}

// PushMain logs what was pushed and returns the answer of the script.
func (r *fakeRepo) PushMain(_ context.Context, commit, expected string) (Pushed, error) {
	n := r.calls("push")
	r.log = append(r.log, "push "+commit+" expecting "+expected)
	step := next(r.pushes, &n)
	return step.pushed, step.err
}

// fakeIntegration is an Integration that answers from a script and records
// what the use case asked of it.
//
// Invariants: Replay offers changes to take, in order, and returns replayed
// when it is set, else the number of changes taken; MoveMain returns moved,
// or local when it is empty.
// Concurrency: not safe for concurrent use; one test owns it.
type fakeIntegration struct {
	local     string
	relation  Relation
	relateErr error
	changes   []Change
	replayed  int
	replayErr error
	heads     map[Side]map[string]chain.TxBlob // HeadTx, by side and directory
	headErr   map[string]error                 // HeadTx fails for these directories
	tipErr    map[string]error                 // HeadTx fails for these directories of the tip
	saved     string                           // SaveLocal
	saveErr   error
	writeErr  error // WriteTx
	keepErr   error // KeepLocal
	moved     string
	moveErr   error

	taken  []Unit          // the units whose changes were taken
	writes []chain.TxWrite // WriteTx
	kept   []Unit          // KeepLocal
	log    []string        // the calls that change something, in order
}

// Local returns the scripted local main.
func (in *fakeIntegration) Local() string { return in.local }

// Relate returns the scripted relation.
func (in *fakeIntegration) Relate(context.Context) (Relation, error) {
	return in.relation, in.relateErr
}

// Replay offers the scripted changes to take and counts the ones taken.
func (in *fakeIntegration) Replay(_ context.Context, take func(Change) bool) (int, error) {
	in.log = append(in.log, "replay")
	if in.replayErr != nil {
		return 0, in.replayErr
	}
	for _, change := range in.changes {
		if take(change) {
			in.taken = append(in.taken, change.Unit)
		}
	}
	if in.replayed != 0 {
		return in.replayed, nil
	}
	return len(in.taken), nil
}

// HeadTx returns the blob the script holds for dir on side.
func (in *fakeIntegration) HeadTx(_ context.Context, side Side, dir string) (chain.TxBlob, bool, error) {
	if err := in.headErr[dir]; err != nil {
		return chain.TxBlob{}, false, err
	}
	if err := in.tipErr[dir]; err != nil && side == Tip {
		return chain.TxBlob{}, false, err
	}
	blob, ok := in.heads[side][dir]
	return blob, ok, nil
}

// SaveLocal returns the scripted conflicts ref.
func (in *fakeIntegration) SaveLocal(context.Context) (string, error) {
	in.log = append(in.log, "save")
	return in.saved, in.saveErr
}

// WriteTx records write.
func (in *fakeIntegration) WriteTx(_ context.Context, write chain.TxWrite) error {
	in.log = append(in.log, "write "+write.StreamPath)
	in.writes = append(in.writes, write)
	return in.writeErr
}

// KeepLocal records unit.
func (in *fakeIntegration) KeepLocal(_ context.Context, unit Unit) error {
	in.log = append(in.log, "keep "+unit.Key)
	in.kept = append(in.kept, unit)
	return in.keepErr
}

// MoveMain returns moved, or local when the script moves nothing.
func (in *fakeIntegration) MoveMain(context.Context) (string, error) {
	in.log = append(in.log, "move")
	if in.moveErr != nil {
		return "", in.moveErr
	}
	if in.moved == "" {
		return in.local, nil
	}
	return in.moved, nil
}

// fakeTx is the encoding of the fake codecs: the fields of a transaction
// joined by "|", which a test reads at a glance. The op is its number.
func fakeTx(tx domain.Transaction) []byte {
	return []byte(strings.Join([]string{
		tx.TxID, strconv.FormatInt(tx.Timestamp, 10), tx.Collection, tx.DocID,
		strconv.Itoa(int(tx.Op)), tx.ParentHash, tx.SchemaVersion, string(tx.Snapshot), string(tx.Patch),
	}, "|"))
}

// fakeHash is the hash of the fake codecs: "h(<data>)" with the separator of
// fakeTx turned into "/", so that a parent link shows what it names and
// still fits in one field of a fake transaction.
func fakeHash(data []byte) string {
	return "h(" + strings.ReplaceAll(string(data), "|", "/") + ")"
}

// fakeCodec encodes and decodes transactions as fakeTx writes them, and
// hashes bytes with fakeHash. It is not one of the shared fakes
// (internal/testutil/fakes) on purpose: those script a result, and these
// tests read what a replay wrote, so the codec must be a round trip whose
// bytes show the transaction and whose hash shows the bytes.
type fakeCodec struct {
	encodeErr error
}

// Encode returns fakeTx of tx, or encodeErr.
func (c fakeCodec) Encode(tx domain.Transaction) ([]byte, error) {
	if c.encodeErr != nil {
		return nil, c.encodeErr
	}
	return fakeTx(tx), nil
}

// Decode reads back what Encode wrote; anything else is an error.
func (fakeCodec) Decode(data []byte) (domain.Transaction, error) {
	parts := strings.Split(string(data), "|")
	if len(parts) != 9 {
		return domain.Transaction{}, errors.New("not a fake transaction")
	}
	ts, _ := strconv.ParseInt(parts[1], 10, 64)
	op, _ := strconv.Atoi(parts[4])
	tx := domain.Transaction{
		TxID: parts[0], Timestamp: ts, Collection: parts[2], DocID: parts[3], Op: domain.TxOp(op),
		ParentHash: parts[5], SchemaVersion: parts[6],
	}
	if parts[7] != "" {
		tx.Snapshot = []byte(parts[7])
	}
	if parts[8] != "" {
		tx.Patch = []byte(parts[8])
	}
	return tx, nil
}

// SumHex returns fakeHash of data.
func (fakeCodec) SumHex(data []byte) string { return fakeHash(data) }

// fakeNow is the time the clock of the services of these tests is stopped
// at (fakes.Clock).
var fakeNow = time.Unix(0, 1_000_000)

// fakeIDFormat is the sequence of the id generator of these tests
// (fakes.SeqIDs): "id-1", "id-2", ...
const fakeIDFormat = "id-%d"

// newTestService returns a service over repo in mode with the fake codecs,
// a clock at fakeNow, ids from "id-1" and waits that return at once.
func newTestService(repo Repository, mode domain.HistoryMode) *Service {
	codec := fakeCodec{}
	s := NewService(repo, chain.Codecs{Encoder: codec, Decoder: codec, Hasher: codec, Clock: fakes.Clock{At: fakeNow}, IDs: &fakes.SeqIDs{Format: fakeIDFormat}}, mode)
	s.sleep = func(context.Context, time.Duration) error { return nil }
	return s
}

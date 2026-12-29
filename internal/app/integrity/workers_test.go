package integrity

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

// Tests of the pool of workers of a verify: what it keeps of the streams it
// verified, that a worker's panic ends the call with an error instead of the
// process, and that no worker outlives the call, also when the store's scan
// panics.

// TestVerifyStreamsKeepsOnlyTheStreamsWithIssues checks the tally of a pass
// over 60 streams, 9 of them broken: every stream is counted, and an
// outcome is kept, in path order, only for the broken ones, so a verify of
// a sound repository keeps nothing per stream. The result of Verify counts
// the same streams as before.
func TestVerifyStreamsKeepsOnlyTheStreamsWithIssues(t *testing.T) {
	store := &scanStore{commit: "c1"}
	var broken []string
	for i := range 60 {
		data := newStreamBuilder(t, fmt.Sprintf("%03d", i)).put(`{"a":1}`).patch(`[{"op":"replace","path":"/a","value":2}]`).data(nil)
		if i%7 == 0 {
			data.Txs = data.Txs[1:] // drop the parent: chain_invalid
			broken = append(broken, data.Path)
		}
		store.streams = append(store.streams, data)
	}
	slices.Sort(broken)

	svc := newScanVerifier(t.TempDir(), store)
	scanned, found, err := svc.verifyStreams(context.Background(), ScanOptions{}, VerifyOptions{Workers: 8})
	if err != nil || scanned.Commit != "c1" {
		t.Fatalf("verifyStreams = %+v, %v", scanned, err)
	}
	var failed []string
	for _, outcome := range found.failed {
		if len(outcome.issues) != 1 || outcome.issues[0].Code != chain.IssueChain {
			t.Errorf("outcome of %s: %+v, want one chain_invalid", outcome.path, outcome.issues)
		}
		failed = append(failed, outcome.path)
	}
	if found.streams != 60 || !reflect.DeepEqual(failed, broken) {
		t.Fatalf("tally: %d stream(s), outcomes of %q; want 60 and those of the broken streams, %q", found.streams, failed, broken)
	}

	result, err := svc.Verify(context.Background(), VerifyOptions{Workers: 8})
	if err != nil || result.Streams != 60 || result.Valid != 60-len(broken) || len(result.Issues) != len(broken) {
		t.Fatalf("Verify = %+v, %v; want 60 streams, %d valid", result, err, 60-len(broken))
	}
}

// panicDecoder is a chain.Decoder that panics on the transactions of one
// document and decodes every other as txv3 does. No call changes it, so the
// workers may call it at once.
type panicDecoder struct {
	docID string // the document whose transactions make it panic
	value any    // what it panics with; nil panics with "decoder exploded on <document id>"
}

// Decode decodes data as txv3, and panics with the scripted value when the
// transaction is of the scripted document.
func (d panicDecoder) Decode(data []byte) (domain.Transaction, error) {
	tx, err := txv3.Decoder{}.Decode(data)
	if err == nil && tx.DocID == d.docID {
		if d.value != nil {
			panic(d.value)
		}
		panic("decoder exploded on " + tx.DocID)
	}
	return tx, err
}

// stoppingStore is a Store whose scan delivers one stream and then waits
// until its context ends before it offers a second one: it observes whether
// the verify stops the scan after the first stream. It keeps no refs.
//
// Concurrency: VerifyService calls a store from the goroutine of Verify
// only; stopped is written there and read by the test after Verify
// returned.
type stoppingStore struct {
	first, second StreamData
	stopped       bool // the context of the scan ended while it waited
}

// ScanStreams hands fn the first stream, waits up to ten seconds for ctx to
// end, records whether it did, then hands fn the second stream and returns
// what fn answers.
func (s *stoppingStore) ScanStreams(ctx context.Context, _ ScanOptions, fn func(StreamData) error) (ScanResult, error) {
	if err := fn(s.first); err != nil {
		return ScanResult{}, err
	}
	select {
	case <-ctx.Done():
		s.stopped = true
	case <-time.After(10 * time.Second):
	}
	return ScanResult{Commit: "c1"}, fn(s.second)
}

// ReadLedgerRef returns no ref.
func (*stoppingStore) ReadLedgerRef(context.Context, string) (string, error) { return "", nil }

// UpdateLedgerRef moves nothing.
func (*stoppingStore) UpdateLedgerRef(context.Context, string, string, string) (bool, error) {
	return false, nil
}

// TestVerifyTurnsAWorkerPanicIntoAnError checks that a panic while a worker
// verifies a stream ends the verify with an error instead of the process:
// the error matches ErrWorkerPanic and names the stream, the value of the
// panic and the worker's stack; the result is zero; the context of the scan
// ends, so the scan stops; and Verify returns, so no worker is left behind
// (it waits for all of them). Before, the panic of a worker goroutine ended
// the whole process, in `serve` every later request with it.
func TestVerifyTurnsAWorkerPanicIntoAnError(t *testing.T) {
	bad := newStreamBuilder(t, "bad").put(`{"a":1}`).data(nil)
	good := newStreamBuilder(t, "good").put(`{"a":1}`).data(nil)
	for _, workers := range []int{1, 4} {
		store := &stoppingStore{first: bad, second: good}
		svc := NewVerifyService(t.TempDir(), store, chain.Codecs{Decoder: panicDecoder{docID: "bad"}, Hasher: hash.SHA256{}, Patcher: jsonpatch.Patcher{}})
		result, err := svc.Verify(context.Background(), VerifyOptions{Workers: workers})
		if !errors.Is(err, ErrWorkerPanic) || !reflect.DeepEqual(result, VerifyResult{}) {
			t.Fatalf("%d worker(s): Verify = %+v, %v; want a zero result and ErrWorkerPanic", workers, result, err)
		}
		text := err.Error()
		if want := "verify worker panicked on " + bad.Path + ": decoder exploded on bad\n"; !strings.HasPrefix(text, want) {
			t.Errorf("%d worker(s): error %q, want it to start with %q", workers, text, want)
		}
		if !strings.Contains(text, "panicDecoder") || !strings.Contains(text, "goroutine ") {
			t.Errorf("%d worker(s): the error does not carry the stack of the worker: %q", workers, text)
		}
		if !store.stopped {
			t.Errorf("%d worker(s): the panic did not end the context of the scan", workers)
		}
		if running := verifyGoroutines(); running != "" {
			t.Errorf("%d worker(s): goroutines of the verify still run:\n%s", workers, running)
		}
	}
}

// TestVerifyKeepsAnErrorAWorkerPanickedWith checks that when the value of
// the panic is an error, as the runtime's are, the error of the verify
// wraps it too: errors.Is reaches the cause behind ErrWorkerPanic.
func TestVerifyKeepsAnErrorAWorkerPanickedWith(t *testing.T) {
	cause := errors.New("index out of range")
	store := &scanStore{commit: "c1", streams: []StreamData{newStreamBuilder(t, "bad").put(`{"a":1}`).data(nil)}}
	svc := NewVerifyService(t.TempDir(), store, chain.Codecs{Decoder: panicDecoder{docID: "bad", value: cause}, Hasher: hash.SHA256{}})
	_, err := svc.Verify(context.Background(), VerifyOptions{Workers: 2})
	if !errors.Is(err, ErrWorkerPanic) || !errors.Is(err, cause) {
		t.Fatalf("Verify = %v, want an error wrapping ErrWorkerPanic and the panic's error", err)
	}
	if want := "verify worker panicked on " + store.streams[0].Path + ": index out of range\n"; !strings.HasPrefix(err.Error(), want) {
		t.Fatalf("error %q, want it to start with %q", err, want)
	}
}

// TestVerifyReportsOnePanicOfMany checks that when every stream makes its
// worker panic, the verify still returns one error that matches
// ErrWorkerPanic and names one of the streams: the first panic is kept, the
// others neither replace it nor escape.
func TestVerifyReportsOnePanicOfMany(t *testing.T) {
	store := &scanStore{commit: "c1"}
	for i := range 40 {
		data := newStreamBuilder(t, "bad").put(fmt.Sprintf(`{"a":%d}`, i)).data(nil)
		data.Path = fmt.Sprintf("%s-%02d", data.Path, i)
		store.streams = append(store.streams, data)
	}
	svc := NewVerifyService(t.TempDir(), store, chain.Codecs{Decoder: panicDecoder{docID: "bad"}, Hasher: hash.SHA256{}})
	_, err := svc.Verify(context.Background(), VerifyOptions{Workers: 8})
	if !errors.Is(err, ErrWorkerPanic) || !strings.Contains(err.Error(), "decoder exploded on bad") {
		t.Fatalf("Verify = %v, want one ErrWorkerPanic", err)
	}
	if n := strings.Count(err.Error(), ErrWorkerPanic.Error()); n != 1 {
		t.Fatalf("the error reports %d panics, want the first alone: %v", n, err)
	}
}

// panickingStore is a Store whose scan delivers its streams and then
// panics, as a defect of a store would. It keeps no refs.
type panickingStore struct {
	streams []StreamData
}

// ScanStreams hands fn every stream and panics with "scan exploded".
func (s panickingStore) ScanStreams(_ context.Context, _ ScanOptions, fn func(StreamData) error) (ScanResult, error) {
	for _, data := range s.streams {
		if err := fn(data); err != nil {
			return ScanResult{}, err
		}
	}
	panic("scan exploded")
}

// ReadLedgerRef returns no ref.
func (panickingStore) ReadLedgerRef(context.Context, string) (string, error) { return "", nil }

// UpdateLedgerRef moves nothing.
func (panickingStore) UpdateLedgerRef(context.Context, string, string, string) (bool, error) {
	return false, nil
}

// TestVerifyEndsItsWorkersWhenTheScanPanics checks that a panic of the
// store's scan, which runs on the caller's goroutine and reaches the caller
// as it always did, leaves no worker behind: the queue is closed and the
// workers awaited on the way out. Before, the workers stayed blocked on the
// queue for the life of the process, one set per such call.
func TestVerifyEndsItsWorkersWhenTheScanPanics(t *testing.T) {
	store := panickingStore{streams: twoStreams(t)}
	svc := NewVerifyService(t.TempDir(), store, chain.Codecs{Decoder: txv3.Decoder{}, Hasher: hash.SHA256{}, Patcher: jsonpatch.Patcher{}})
	func() {
		defer func() {
			if cause := recover(); cause != "scan exploded" {
				t.Fatalf("Verify panicked with %v, want the panic of the scan", cause)
			}
		}()
		result, err := svc.Verify(context.Background(), VerifyOptions{Workers: 4})
		t.Fatalf("Verify returned %+v, %v; want the panic of the scan", result, err)
	}()
	if running := verifyGoroutines(); running != "" {
		t.Fatalf("workers outlived the verify:\n%s", running)
	}
}

// verifyGoroutines returns the stacks of the goroutines that are inside a
// method of VerifyService, "" when there is none: after a Verify returned
// or panicked, the workers it left behind. A worker that was awaited is
// gone at once; one that was left behind waits on its queue for ever, so
// the stacks are read again for up to two seconds before they are reported.
// The tests of this package do not run in parallel, so no other verify is
// running.
//
// Time: O(g) per reading | Space: O(g), where g is the size of the stacks
// of every goroutine of the process.
func verifyGoroutines() string {
	var running []string
	for deadline := time.Now().Add(2 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		buf := make([]byte, 1<<16)
		n := runtime.Stack(buf, true)
		for n == len(buf) { // the dump was cut: read it again, whole
			buf = make([]byte, 2*len(buf))
			n = runtime.Stack(buf, true)
		}
		running = running[:0]
		for _, stack := range bytes.Split(buf[:n], []byte("\n\n")) {
			if bytes.Contains(stack, []byte("integrity.(*VerifyService).")) {
				running = append(running, string(stack))
			}
		}
		if len(running) == 0 || time.Now().After(deadline) {
			return strings.Join(running, "\n\n")
		}
	}
}

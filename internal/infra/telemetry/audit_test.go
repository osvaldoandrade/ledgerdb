package telemetry

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// Tests of how the audit log survives a destination that fails (review
// C21): the errors reach a caller or OnError, the records written after a
// failure reach the destination as whole lines, and Close always closes the
// file.

// flakyWriter is a destination that lets its first ok writes through, then
// fails the next fail writes, each after accepting at most accept bytes,
// and then writes like a buffer again. Safe for the flusher and the test
// goroutine at once.
type flakyWriter struct {
	mu     sync.Mutex
	ok     int          // writes that succeed before the failures start
	fail   int          // writes that fail after those
	accept int          // bytes a failing write keeps before it fails
	err    error        // the error of a failing write
	out    bytes.Buffer // what reached the destination
}

// Write keeps p, or the first accept bytes of it with w.err while failures
// remain after the ok writes.
func (w *flakyWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	switch {
	case w.ok > 0:
		w.ok--
	case w.fail > 0:
		w.fail--
		n := min(w.accept, len(p))
		w.out.Write(p[:n])
		return n, w.err
	}
	return w.out.Write(p)
}

// String returns what reached the destination so far.
func (w *flakyWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.out.String()
}

// errorLog collects the errors OnError receives; safe for concurrent use,
// as OnError must be.
type errorLog struct {
	mu   sync.Mutex
	errs []error
}

// add records err.
func (l *errorLog) add(err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.errs = append(l.errs, err)
}

// all returns a copy of the errors recorded so far.
func (l *errorLog) all() []error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]error(nil), l.errs...)
}

// auditTo returns a logger writing to dest as for "-", on the fixed clock of
// charAuditClock, whose OnError records into reported and fails the test
// when it is called with the logger's lock held. The logger is closed when
// the test ends.
//
// Time: O(1) | Space: O(1), the logger's buffer.
func auditTo(t *testing.T, dest io.Writer, reported *errorLog) *AuditLogger {
	t.Helper()
	var logger *AuditLogger
	logger, err := NewAuditLogger(AuditOptions{Path: "-", Stdout: dest, OnError: func(err error) {
		if !logger.mu.TryLock() {
			t.Error("OnError was called with the logger's lock held")
		} else {
			logger.mu.Unlock()
		}
		reported.add(err)
	}})
	if err != nil {
		t.Fatalf("NewAuditLogger: %v", err)
	}
	logger.clock = charAuditClock().Now
	t.Cleanup(func() { _ = logger.Close() })
	return logger
}

// auditEvent is the applied tx whose record auditLine renders.
func auditEvent(id string) indexapp.TxEvent {
	return indexapp.TxEvent{TxID: id, Collection: "users", DocID: "u1", Op: "put"}
}

// auditLine is the line the logger of auditTo writes for auditEvent(id).
func auditLine(id string) string {
	return `{"ts":"2023-11-14T19:13:20.123456789Z","tx_id":"` + id + `","collection":"users","doc_id":"u1","op":"put","actor":"index-watch"}` + "\n"
}

// TestAuditFlushErrorDropsOnlyItsRecords checks that a failed Flush loses the
// records it failed to write and no others: a record written afterwards
// reaches the destination. Flush returns the destination's error as it is,
// and OnError does not receive it a second time. The buffer used to keep the
// error and drop every later record without a word.
func TestAuditFlushErrorDropsOnlyItsRecords(t *testing.T) {
	full := errors.New("no space left on device")
	dest := &flakyWriter{fail: 1, err: full}
	reported := &errorLog{}
	logger := auditTo(t, dest, reported)

	logger.OnTxApplied(auditEvent("t1"))
	if err := logger.Flush(); err != full {
		t.Fatalf("Flush = %v, want the destination's error as it is", err)
	}
	logger.OnTxApplied(auditEvent("t2"))
	if err := logger.Close(); err != nil {
		t.Fatalf("Close = %v", err)
	}
	testutil.EqualText(t, "destination", dest.String(), auditLine("t2"))
	if errs := reported.all(); len(errs) != 0 {
		t.Fatalf("OnError received %v, which Flush returned", errs)
	}
}

// TestAuditSpillErrorGoesToOnError checks the error of a full buffer that
// cannot spill, which OnTxApplied cannot return: OnError receives it, once
// and without the logger's lock, and the records written after it reach
// the destination on Close. 33 records of 123 bytes fit in the 4096-byte
// buffer and the 34th fills it, so the failed spill loses those 34.
func TestAuditSpillErrorGoesToOnError(t *testing.T) {
	full := errors.New("no space left on device")
	dest := &flakyWriter{fail: 1, err: full}
	reported := &errorLog{}
	logger := auditTo(t, dest, reported)

	for i := range 34 {
		logger.OnTxApplied(auditEvent(fmt.Sprintf("t%03d", i)))
	}
	if errs := reported.all(); len(errs) != 1 || errs[0] != full {
		t.Fatalf("OnError received %v, want the destination's error once", errs)
	}
	logger.OnTxApplied(auditEvent("t034"))
	logger.OnTxApplied(auditEvent("t035"))
	if err := logger.Close(); err != nil {
		t.Fatalf("Close = %v", err)
	}
	testutil.EqualText(t, "destination", dest.String(), auditLine("t034")+auditLine("t035"))
}

// TestAuditFlusherErrorGoesToOnError checks the error of a flush on a tick
// of the flusher, which no caller waits for: OnError receives it, and the
// next tick writes the records written after it. The flusher used to drop
// the error and leave it in the buffer, which then dropped every record.
func TestAuditFlusherErrorGoesToOnError(t *testing.T) {
	full := errors.New("no space left on device")
	dest := &flakyWriter{fail: 1, err: full}
	reported := &errorLog{}
	logger := auditTo(t, dest, reported)
	logger.Start(context.Background(), time.Millisecond)

	logger.OnTxApplied(auditEvent("t1"))
	testutil.WaitFor(t, "the flusher's error", func() bool { return len(reported.all()) > 0 })
	logger.OnTxApplied(auditEvent("t2"))
	testutil.WaitFor(t, "the next tick to write t2", func() bool { return dest.String() != "" })
	if err := logger.Close(); err != nil {
		t.Fatalf("Close = %v", err)
	}
	if errs := reported.all(); len(errs) != 1 || errs[0] != full {
		t.Fatalf("OnError received %v, want the destination's error once", errs)
	}
	testutil.EqualText(t, "destination", dest.String(), auditLine("t2"))
}

// TestAuditFailureEndsTheCutLine checks what follows a failure that leaves
// the destination inside a record: a write that stopped part way (a disk
// that fills during the write), or a spill that cut a record in two before
// the next flush failed. The next batch starts with a newline, so the
// records written after the failure are lines of their own instead of being
// glued to the cut one.
func TestAuditFailureEndsTheCutLine(t *testing.T) {
	full := errors.New("no space left on device")
	t.Run("a write that stopped part way", func(t *testing.T) {
		dest := &flakyWriter{fail: 1, accept: 10, err: full}
		logger := auditTo(t, dest, &errorLog{})
		logger.OnTxApplied(auditEvent("t1"))
		if err := logger.Flush(); err != full {
			t.Fatalf("Flush = %v, want the destination's error", err)
		}
		logger.OnTxApplied(auditEvent("t2"))
		if err := logger.Close(); err != nil {
			t.Fatalf("Close = %v", err)
		}
		testutil.EqualText(t, "destination", dest.String(), auditLine("t1")[:10]+"\n"+auditLine("t2"))
	})
	t.Run("a spill that cut a record, then a failed flush", func(t *testing.T) {
		dest := &flakyWriter{ok: 1, fail: 1, err: full}
		logger := auditTo(t, dest, &errorLog{})
		var all strings.Builder
		for i := range 40 {
			id := fmt.Sprintf("t%03d", i)
			logger.OnTxApplied(auditEvent(id))
			all.WriteString(auditLine(id))
		}
		if err := logger.Flush(); err != full {
			t.Fatalf("Flush = %v, want the destination's error", err)
		}
		logger.OnTxApplied(auditEvent("t040"))
		if err := logger.Close(); err != nil {
			t.Fatalf("Close = %v", err)
		}
		testutil.EqualText(t, "destination", dest.String(), all.String()[:4096]+"\n"+auditLine("t040"))
	})
}

// failingFile is a destination the logger owns, as a file it opened: every
// write fails with err, and Close records that it ran and returns closeErr.
// One test goroutine uses it; it has no lock.
type failingFile struct {
	err, closeErr error
	closed        bool
}

// Write fails with f.err, writing nothing.
func (f *failingFile) Write([]byte) (int, error) { return 0, f.err }

// Close records the call and returns f.closeErr.
func (f *failingFile) Close() error {
	f.closed = true
	return f.closeErr
}

// TestAuditCloseClosesTheFileWhenTheFlushFails checks that Close releases
// the file even when its final flush fails, and returns the errors of both,
// joined: a single one reads as itself, and errors.Is matches each. Close
// used to return the flush's error and leave the file open.
func TestAuditCloseClosesTheFileWhenTheFlushFails(t *testing.T) {
	full := errors.New("no space left on device")
	t.Run("a file on disk", func(t *testing.T) {
		logger, _ := charAuditFile(t)
		file := logger.closer.(*os.File)
		logger.dest.w = charFailingWriter{err: full} // the disk is full from now on
		logger.OnTxApplied(auditEvent("t1"))
		if err := logger.Close(); !errors.Is(err, full) || err.Error() != full.Error() {
			t.Fatalf("Close = %v, want the flush's error", err)
		}
		if _, err := file.Write([]byte("x")); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("writing the file after Close: %v, want os.ErrClosed: the file was left open", err)
		}
	})
	t.Run("a close that fails too", func(t *testing.T) {
		closeErr := errors.New("input/output error")
		file := &failingFile{err: full, closeErr: closeErr}
		logger, err := NewAuditLogger(AuditOptions{Path: "-", Stdout: file})
		if err != nil {
			t.Fatalf("NewAuditLogger: %v", err)
		}
		logger.closer = file
		logger.OnTxApplied(auditEvent("t1"))
		err = logger.Close()
		if !file.closed {
			t.Fatal("Close left the file open")
		}
		if !errors.Is(err, full) || !errors.Is(err, closeErr) || err.Error() != full.Error()+"\n"+closeErr.Error() {
			t.Fatalf("Close = %q, want both errors joined", err)
		}
	})
}

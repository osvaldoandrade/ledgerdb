package telemetry

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
)

// Characterization tests of the audit log (audit.go). They pin the bytes
// `index watch --audit-log` writes, when they reach the file, and how the log
// is opened and closed, so that a refactor of the file handling cannot change
// what a consumer of the log reads.

// charAuditClock starts in a zone that is not UTC, on an instant with
// nanoseconds, so the conversion and the precision of "ts" both show. Each
// call returns a clock of its own, which a test moves with Advance.
func charAuditClock() *fakes.ManualClock {
	return fakes.NewManualClock(time.Date(2023, 11, 14, 22, 13, 20, 123456789, time.FixedZone("UTC+3", 3*60*60)))
}

// charAuditFile opens an audit logger on a new file under t.TempDir and
// closes it when the test ends, whatever the test did with it. It fails the
// test when the logger cannot be created.
//
// Time: O(1) | Space: O(1): one file is created, and closed at the end.
func charAuditFile(t *testing.T) (*AuditLogger, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "audit.jsonl")
	logger, err := NewAuditLogger(AuditOptions{Path: path})
	if err != nil {
		t.Fatalf("NewAuditLogger: %v", err)
	}
	t.Cleanup(func() { _ = logger.Close() })
	return logger, path
}

// charReadFile returns the content of the file at path and fails the test
// when it cannot be read.
//
// Time: O(n) | Space: O(n), where n is the size of the file.
func charReadFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(data)
}

// charFlusherStopped reports whether the background flusher has ended.
func charFlusherStopped(logger *AuditLogger) bool {
	select {
	case <-logger.done:
		return true
	default:
		return false
	}
}

// TestCharAuditRecordBytes pins the exact line written for an applied tx:
// the six keys and their order (ts, tx_id, collection, doc_id, op, actor),
// the fixed actor "index-watch", "ts" as RFC 3339 in UTC with up to nine
// fractional digits and no trailing zeros, one "\n" after every record, the
// HTML-safe escaping of <, > and & and the escaping of U+2028, and that
// empty fields are written, not omitted. Consumers parse these lines; a
// refactor that swaps the JSON encoder (the module also carries
// go-json-experiment, which does not escape HTML) or renames a field would
// change them.
func TestCharAuditRecordBytes(t *testing.T) {
	var out bytes.Buffer
	logger, err := NewAuditLogger(AuditOptions{Path: "-", Stdout: &out})
	if err != nil {
		t.Fatalf("NewAuditLogger: %v", err)
	}
	clock := charAuditClock()
	logger.clock = clock.Now

	logger.OnTxApplied(indexapp.TxEvent{TxID: "01HZX3Y7Q8RM5W2N4T6V8B0C1D", Collection: "users", DocID: "u1", Op: "put"})
	clock.Advance(876543211 * time.Nanosecond) // lands on a whole second
	logger.OnTxApplied(indexapp.TxEvent{TxID: "t2", Collection: `a<b>&"c"`, DocID: "línea\u2028dos\\", Op: "delete"})
	clock.Advance(500 * time.Millisecond)
	logger.OnTxApplied(indexapp.TxEvent{})
	if err := logger.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	want := `{"ts":"2023-11-14T19:13:20.123456789Z","tx_id":"01HZX3Y7Q8RM5W2N4T6V8B0C1D","collection":"users","doc_id":"u1","op":"put","actor":"index-watch"}` + "\n" +
		`{"ts":"2023-11-14T19:13:21Z","tx_id":"t2","collection":"a\u003cb\u003e\u0026\"c\"","doc_id":"línea\u2028dos\\","op":"delete","actor":"index-watch"}` + "\n" +
		`{"ts":"2023-11-14T19:13:21.5Z","tx_id":"","collection":"","doc_id":"","op":"","actor":"index-watch"}` + "\n"
	testutil.EqualText(t, "audit log", out.String(), want)

	// The exported record type renders the same keys.
	if got := fmt.Sprintf("%+v", AuditRecord{Timestamp: "a", TxID: "b", Collection: "c", DocID: "d", Op: "e", Actor: "f"}); got != "{Timestamp:a TxID:b Collection:c DocID:d Op:e Actor:f}" {
		t.Fatalf("AuditRecord fields changed: %s", got)
	}
}

// TestCharAuditRecordsAreBufferedUntilFlushOrClose pins when records reach
// the file: not when they are written (they wait in a buffer), but on Flush
// and on Close. A reader that tails the file sees nothing until then. A
// refactor that writes straight to the file would change the I/O cost of
// every applied tx; one that forgets the flush in Close would lose the tail
// of the log.
func TestCharAuditRecordsAreBufferedUntilFlushOrClose(t *testing.T) {
	logger, path := charAuditFile(t)
	clock := charAuditClock()
	logger.clock = clock.Now
	const first = `{"ts":"2023-11-14T19:13:20.123456789Z","tx_id":"t1","collection":"users","doc_id":"u1","op":"put","actor":"index-watch"}` + "\n"
	const second = `{"ts":"2023-11-14T19:13:20.123456789Z","tx_id":"t2","collection":"users","doc_id":"u2","op":"put","actor":"index-watch"}` + "\n"

	// The file exists from the moment the logger is created.
	if got := charReadFile(t, path); got != "" {
		t.Fatalf("a new audit log holds %q", got)
	}
	logger.OnTxApplied(indexapp.TxEvent{TxID: "t1", Collection: "users", DocID: "u1", Op: "put"})
	if got := charReadFile(t, path); got != "" {
		t.Fatalf("a record reached the file before any flush: %q", got)
	}
	if err := logger.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	testutil.EqualText(t, "file after Flush", charReadFile(t, path), first)

	logger.OnTxApplied(indexapp.TxEvent{TxID: "t2", Collection: "users", DocID: "u2", Op: "put"})
	testutil.EqualText(t, "file before Close", charReadFile(t, path), first)
	if err := logger.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	testutil.EqualText(t, "file after Close", charReadFile(t, path), first+second)
}

// TestCharAuditBufferSpillsInBlocksOf4096Bytes pins what happens when
// records outgrow the buffer before any flush: the file grows in blocks of
// exactly 4096 bytes (the default size of the buffered writer), so between
// flushes it can end in the middle of a record. A consumer that tails the
// log must already cope with that; a refactor that changes the buffer size
// changes how much can be lost on a crash and where the file may be cut.
func TestCharAuditBufferSpillsInBlocksOf4096Bytes(t *testing.T) {
	logger, path := charAuditFile(t)
	clock := charAuditClock()
	logger.clock = clock.Now

	// 33 records of 123 bytes fit in the buffer (4059 bytes); the 34th
	// fills it.
	var want strings.Builder
	record := func(i int) {
		id := fmt.Sprintf("t%03d", i)
		logger.OnTxApplied(indexapp.TxEvent{TxID: id, Collection: "users", DocID: "u1", Op: "put"})
		want.WriteString(`{"ts":"2023-11-14T19:13:20.123456789Z","tx_id":"` + id + `","collection":"users","doc_id":"u1","op":"put","actor":"index-watch"}` + "\n")
	}
	for i := range 33 {
		record(i)
	}
	if want.Len() != 33*123 {
		t.Fatalf("the test expects records of 123 bytes, got %d bytes for 33", want.Len())
	}
	if got := charReadFile(t, path); got != "" {
		t.Fatalf("%d buffered bytes already reached the file: %q", want.Len(), got)
	}

	for i := 33; i < 70; i++ {
		record(i)
	}
	all := want.String() // 8610 bytes: two full blocks and a rest
	spilled := charReadFile(t, path)
	if len(spilled) != 2*4096 || spilled != all[:2*4096] {
		t.Fatalf("expected exactly the first two blocks of 4096 bytes in the file, got %d bytes", len(spilled))
	}
	if strings.HasSuffix(spilled, "\n") {
		t.Fatal("the test expects the spilled bytes to end inside a record")
	}
	if err := logger.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	testutil.EqualText(t, "file after Close", charReadFile(t, path), all)
}

// TestCharAuditFlushesOnTheInterval pins the background flusher: after
// Start, a record reaches the file without Flush or Close, within the
// interval given to Start. It is what bounds how stale the file can be while
// the watcher runs. A refactor that drops the goroutine, or starts it with
// another interval, would leave records in memory until the process exits.
func TestCharAuditFlushesOnTheInterval(t *testing.T) {
	logger, path := charAuditFile(t)
	logger.Start(context.Background(), 5*time.Millisecond)
	logger.OnTxApplied(indexapp.TxEvent{TxID: "t1", Collection: "users", DocID: "u1", Op: "put"})

	testutil.WaitFor(t, "the interval flush", func() bool {
		return strings.Contains(charReadFile(t, path), `"tx_id":"t1"`)
	})
	if charFlusherStopped(logger) {
		t.Fatal("the flusher stopped by itself")
	}
	if err := logger.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !charFlusherStopped(logger) {
		t.Fatal("Close returned while the flusher was still running")
	}
}

// TestCharAuditStartDefaultsToOneSecond pins the interval Start uses when it
// is given zero (what `--audit-flush-interval 0` passes): one second. The
// test waits for the first flush and checks it did not come earlier. Without
// the default, time.NewTicker would panic on a zero interval, so a refactor
// that moves the default elsewhere must keep it.
//
// It runs on the fake clock of a synctest bubble, which moves only while
// the test and the flusher both wait: the second passes at once, and the
// time the test measures is the flusher's interval, not the machine's load.
func TestCharAuditStartDefaultsToOneSecond(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		logger, path := charAuditFile(t)
		logger.OnTxApplied(indexapp.TxEvent{TxID: "t1", Collection: "users", DocID: "u1", Op: "put"})

		started := time.Now()
		logger.Start(context.Background(), 0)
		testutil.WaitFor(t, "the first flush of the default interval", func() bool {
			return charReadFile(t, path) != ""
		})
		// The flush cannot be seen before it happened, so this bound holds on
		// any machine, however slow.
		if waited := time.Since(started); waited < time.Second {
			t.Fatalf("the first flush came after %v, before the default interval of 1 s", waited)
		}
		// The wait of this test used to give up after ten seconds, so a
		// default far above a second failed it too; the shared wait is more
		// patient, and the bound is kept here.
		if waited := time.Since(started); waited > 10*time.Second {
			t.Fatalf("the first flush came after %v, long after the default interval of 1 s", waited)
		}
	})
}

// TestCharAuditFlushIntervalComesOnlyFromStart pins two things about the
// interval that the names do not suggest. AuditOptions.FlushInterval is
// never read: a logger that was not started does not flush by itself,
// whatever the option says. And only the first Start counts: a second call
// with a shorter interval changes nothing. Both are negative checks, so they
// let 150 ms pass, during which a flusher at 1 ms fires 150 times. A
// refactor that wires the option, or lets Start restart the flusher, would
// change when records reach the file.
//
// The 150 ms pass on the fake clock of a synctest bubble: it moves only
// while the test sleeps and every flusher waits for its ticker, and fires
// every tick that falls in between. On the wall clock a stalled machine
// could let the sleep end before a wrong flusher had run once, and the
// checks would pass for no reason.
func TestCharAuditFlushIntervalComesOnlyFromStart(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	synctest.Test(t, func(t *testing.T) {
		optionOnly, err := NewAuditLogger(AuditOptions{Path: filepath.Join(dir, "option.jsonl"), FlushInterval: time.Millisecond})
		if err != nil {
			t.Fatalf("NewAuditLogger: %v", err)
		}
		t.Cleanup(func() { _ = optionOnly.Close() })
		optionOnly.OnTxApplied(indexapp.TxEvent{TxID: "t1"})

		startedTwice, err := NewAuditLogger(AuditOptions{Path: filepath.Join(dir, "twice.jsonl")})
		if err != nil {
			t.Fatalf("NewAuditLogger: %v", err)
		}
		t.Cleanup(func() { _ = startedTwice.Close() })
		startedTwice.Start(context.Background(), time.Hour)
		startedTwice.Start(context.Background(), time.Millisecond)
		startedTwice.OnTxApplied(indexapp.TxEvent{TxID: "t1"})

		time.Sleep(150 * time.Millisecond)
		if got := charReadFile(t, filepath.Join(dir, "option.jsonl")); got != "" {
			t.Fatalf("a logger that was never started flushed %q", got)
		}
		if got := charReadFile(t, filepath.Join(dir, "twice.jsonl")); got != "" {
			t.Fatalf("the second Start replaced the interval of the first: %q", got)
		}
		if optionOnly.started.Load() || !startedTwice.started.Load() {
			t.Fatal("only Start marks the logger as started")
		}
	})
}

// TestCharAuditContextStopsTheFlusherNotTheLog pins the shutdown order of
// the watch command: its context is cancelled first, which ends the
// background flusher, and Close runs afterwards. Records written in between
// (the batch that was committing when the signal arrived) must still be
// flushed by Close, and Close must not wait for a flusher that is already
// gone. A refactor of the goroutine's ownership could deadlock Close here or
// drop those records.
func TestCharAuditContextStopsTheFlusherNotTheLog(t *testing.T) {
	logger, path := charAuditFile(t)
	ctx, cancel := context.WithCancel(context.Background())
	logger.Start(ctx, time.Hour)

	cancel()
	testutil.WaitFor(t, "the flusher to stop with its context", func() bool { return charFlusherStopped(logger) })

	logger.OnTxApplied(indexapp.TxEvent{TxID: "late", Collection: "users", DocID: "u1", Op: "put"})
	if got := charReadFile(t, path); got != "" {
		t.Fatalf("a record was flushed without a flusher: %q", got)
	}
	if err := logger.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := charReadFile(t, path); !strings.Contains(got, `"tx_id":"late"`) || strings.Count(got, "\n") != 1 {
		t.Fatalf("Close did not flush the record written after the cancel: %q", got)
	}
}

// charFailingWriter fails every write.
type charFailingWriter struct {
	err error
}

// Write fails with w.err, writing nothing.
func (w charFailingWriter) Write([]byte) (int, error) { return 0, w.err }

// TestCharAuditWriteErrorsSurfaceOnFlushAndClose pins what happens when the
// destination cannot be written (a full disk, a closed pipe): writing a
// record never reports it, because the record only goes to the buffer; Flush
// and Close return the error of the destination as it is, for the records
// they failed to write. Those records are dropped with the error, so a
// second Close, with nothing left to write, returns nil. (It used to return
// the first error again: the buffer kept the error and dropped every record
// written after it, review C21.) A refactor must not turn the error into a
// panic or a retry loop.
func TestCharAuditWriteErrorsSurfaceOnFlushAndClose(t *testing.T) {
	full := errors.New("no space left on device")
	logger, err := NewAuditLogger(AuditOptions{Path: "-", Stdout: charFailingWriter{err: full}})
	if err != nil {
		t.Fatalf("NewAuditLogger: %v", err)
	}
	logger.OnTxApplied(indexapp.TxEvent{TxID: "t1"})
	if err := logger.Flush(); err != full {
		t.Fatalf("Flush = %v, want the destination's error", err)
	}
	logger.OnTxApplied(indexapp.TxEvent{TxID: "t2"})
	if err := logger.Close(); err != full {
		t.Fatalf("Close = %v, want the destination's error", err)
	}
	if err := logger.Close(); err != nil {
		t.Fatalf("second Close = %v, want nil: the records that failed were dropped with the error", err)
	}
}

// charClosableBuffer records whether somebody closed it.
type charClosableBuffer struct {
	bytes.Buffer
	closed bool
}

// Close records that somebody closed the buffer.
func (c *charClosableBuffer) Close() error {
	c.closed = true
	return nil
}

// TestCharAuditCloseTwice pins what a second Close does. It never blocks or
// panics, with or without a started flusher. For a log on a file it returns
// the error of closing the file again ("file already closed"): repeating
// Close is safe, but not silent. The comment of Close once promised more
// ("safe to call multiple times"); it now says this, and the behaviour is
// pinned as it is. For "-" both calls return nil, and the stream is never
// closed even when it could be: the logger does not own the command's
// stdout.
func TestCharAuditCloseTwice(t *testing.T) {
	for _, started := range []bool{false, true} {
		logger, path := charAuditFile(t)
		if started {
			logger.Start(context.Background(), time.Hour)
		}
		logger.OnTxApplied(indexapp.TxEvent{TxID: "t1"})
		if err := logger.Close(); err != nil {
			t.Fatalf("started=%v: first Close: %v", started, err)
		}
		before := charReadFile(t, path)

		err := logger.Close()
		if !errors.Is(err, os.ErrClosed) || err.Error() != "close "+path+": file already closed" {
			t.Fatalf("started=%v: second Close = %v, want the file's \"already closed\" error", started, err)
		}
		if after := charReadFile(t, path); after != before || strings.Count(after, "\n") != 1 {
			t.Fatalf("started=%v: the second Close changed the file: %q", started, after)
		}
	}

	out := &charClosableBuffer{}
	logger, err := NewAuditLogger(AuditOptions{Path: "-", Stdout: out})
	if err != nil {
		t.Fatalf("NewAuditLogger: %v", err)
	}
	logger.Start(context.Background(), time.Hour)
	logger.OnTxApplied(indexapp.TxEvent{TxID: "t1"})
	for call := 1; call <= 2; call++ {
		if err := logger.Close(); err != nil {
			t.Fatalf("Close %d on stdout: %v", call, err)
		}
	}
	if out.closed || strings.Count(out.String(), "\n") != 1 {
		t.Fatalf("stdout closed=%v, content %q", out.closed, out.String())
	}
}

// TestCharAuditDashWithoutStreamUsesProcessStdout pins the fallback of "-":
// with no stream in the options the records go to os.Stdout, as it is when
// the logger is created, and Close leaves it open. The watch command always
// passes its own stream; the fallback is what an embedder gets. A refactor
// that moves the choice of the stream to the composition root must keep it.
func TestCharAuditDashWithoutStreamUsesProcessStdout(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stdout.txt")
	standIn, err := os.Create(path)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	defer func() { _ = standIn.Close() }()

	original := os.Stdout
	os.Stdout = standIn
	logger, err := NewAuditLogger(AuditOptions{Path: "-"})
	os.Stdout = original
	if err != nil {
		t.Fatalf("NewAuditLogger: %v", err)
	}

	logger.OnTxApplied(indexapp.TxEvent{TxID: "t1", Collection: "users", DocID: "u1", Op: "put"})
	if err := logger.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := standIn.WriteString("still open\n"); err != nil {
		t.Fatalf("Close closed the process stdout: %v", err)
	}
	got := charReadFile(t, path)
	if !strings.Contains(got, `"tx_id":"t1"`) || !strings.HasSuffix(got, "\"}\nstill open\n") {
		t.Fatalf("unexpected content on the stand-in for stdout: %q", got)
	}
}

// TestCharAuditOpenRules pins how the destination is opened: an empty path
// is the error "audit log path is empty"; a path that cannot be opened is
// `open audit log "<path>": <cause>` with the cause in the chain; an existing
// file is appended to, never truncated; and a new file gets mode 0644 (less
// what the umask removes). An operator who rotates or pre-creates the log
// depends on the append; the CLI prints the errors as they are.
func TestCharAuditOpenRules(t *testing.T) {
	if _, err := NewAuditLogger(AuditOptions{}); err == nil || err.Error() != "audit log path is empty" {
		t.Fatalf("empty path: %v", err)
	}
	// Stdout is only used for "-": it does not make an empty path valid.
	if _, err := NewAuditLogger(AuditOptions{Stdout: &bytes.Buffer{}}); err == nil || err.Error() != "audit log path is empty" {
		t.Fatalf("empty path with a stream: %v", err)
	}

	dir := t.TempDir()
	missing := filepath.Join(dir, "missing", "audit.jsonl")
	_, err := NewAuditLogger(AuditOptions{Path: missing})
	if err == nil || !errors.Is(err, fs.ErrNotExist) || !strings.HasPrefix(err.Error(), fmt.Sprintf("open audit log %q: open ", missing)) {
		t.Fatalf("path in a missing directory: %v", err)
	}
	if _, statErr := os.Stat(filepath.Dir(missing)); !errors.Is(statErr, fs.ErrNotExist) {
		t.Fatal("the logger created the missing directory")
	}

	path := filepath.Join(dir, "audit.jsonl")
	if err := os.WriteFile(path, []byte("earlier line\n"), 0o600); err != nil {
		t.Fatalf("seed: %v", err)
	}
	for _, id := range []string{"t1", "t2"} {
		logger, err := NewAuditLogger(AuditOptions{Path: path})
		if err != nil {
			t.Fatalf("NewAuditLogger: %v", err)
		}
		logger.OnTxApplied(indexapp.TxEvent{TxID: id})
		if err := logger.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}
	lines := strings.Split(strings.TrimSuffix(charReadFile(t, path), "\n"), "\n")
	if len(lines) != 3 || lines[0] != "earlier line" || !strings.Contains(lines[1], `"tx_id":"t1"`) || !strings.Contains(lines[2], `"tx_id":"t2"`) {
		t.Fatalf("the log was not appended to: %q", lines)
	}

	if runtime.GOOS != "windows" { // Windows has no permission bits to compare
		created := filepath.Join(dir, "created.jsonl")
		logger, err := NewAuditLogger(AuditOptions{Path: created})
		if err != nil {
			t.Fatalf("NewAuditLogger: %v", err)
		}
		if err := logger.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		info, err := os.Stat(created)
		if err != nil {
			t.Fatalf("stat: %v", err)
		}
		if perm := info.Mode().Perm(); perm&^0o644 != 0 || perm&0o600 != 0o600 {
			t.Fatalf("a new audit log has mode %v, want 0644 less the umask", perm)
		}
	}
}

// TestCharAuditIgnoresSyncLevelCallbacks pins that the audit log holds
// applied transactions and nothing else: sync errors, durations and
// successes write no line. The log is documented as a faithful record of
// applied txs; a refactor that unifies the observers could start logging the
// other events.
func TestCharAuditIgnoresSyncLevelCallbacks(t *testing.T) {
	var out bytes.Buffer
	logger, err := NewAuditLogger(AuditOptions{Path: "-", Stdout: &out})
	if err != nil {
		t.Fatalf("NewAuditLogger: %v", err)
	}
	var observer indexapp.Observer = logger
	observer.OnSyncError("users", "missing_document")
	observer.OnSyncDuration(1.5)
	observer.OnSyncSuccess(indexapp.SyncResult{Commits: 3, UniqueViolations: 1})
	if err := logger.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if out.Len() != 0 {
		t.Fatalf("sync-level callbacks wrote %q", out.String())
	}
}

// TestCharAuditRecordsStayWholeUnderConcurrentFlushes pins the locking:
// records are written from the sync loop while the background flusher
// flushes, and every line still comes out whole and exactly once. Run with
// -race it also proves the buffer is guarded. A refactor that drops the
// mutex, or flushes outside it, would interleave or corrupt lines.
func TestCharAuditRecordsStayWholeUnderConcurrentFlushes(t *testing.T) {
	logger, path := charAuditFile(t)
	logger.Start(context.Background(), time.Millisecond)

	const writers, perWriter = 4, 250
	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range perWriter {
				logger.OnTxApplied(indexapp.TxEvent{TxID: fmt.Sprintf("w%d-%03d", w, i), Collection: "users", DocID: "u1", Op: "put"})
				if i%50 == 0 {
					_ = logger.Flush()
				}
			}
		}()
	}
	testutil.WaitGroup(t, "the writers of the audit log", &wg)
	if err := logger.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	lines := strings.Split(strings.TrimSuffix(charReadFile(t, path), "\n"), "\n")
	if len(lines) != writers*perWriter {
		t.Fatalf("expected %d lines, got %d", writers*perWriter, len(lines))
	}
	// Each writer's records must come whole, once, and in its own order.
	next := make([]int, writers)
	for _, line := range lines {
		rest, hasStart := strings.CutPrefix(line, `{"ts":"`)
		_, rest, hasID := strings.Cut(rest, `","tx_id":"`)
		id, tail, _ := strings.Cut(rest, `"`)
		if !hasStart || !hasID || tail != `,"collection":"users","doc_id":"u1","op":"put","actor":"index-watch"}` {
			t.Fatalf("a line is not a whole record: %q", line)
		}
		var w, i int
		if _, err := fmt.Sscanf(id, "w%d-%d", &w, &i); err != nil || w < 0 || w >= writers {
			t.Fatalf("unexpected tx id %q (%v)", id, err)
		}
		if i != next[w] {
			t.Fatalf("writer %d: record %d came when %d was due", w, i, next[w])
		}
		next[w]++
	}
}

package cli

import (
	"context"
	"errors"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
)

// Tests of the streams of index watch, on a fake Index: its stdout, which
// the audit log shares, and its stderr, which only the goroutine of the
// watch loop writes.

// watchIndex is an Index for index watch: its sync is itself and applies
// one commit each time, its audit log writes records to the stdout it is
// given from a goroutine of its own until it is closed, and its metrics
// server fails when the test says so.
//
// Concurrency: the fields set before the command runs are only read by it;
// syncs is written by the goroutine of the watch loop alone.
type watchIndex struct {
	Index // nil: query explain is not reached

	closeErr error         // what closing the audit log returns
	onSync   func(n int)   // called by every sync with its number, from 1
	metrics  func(error)   // the error callback the metrics server was given
	audit    func(error)   // the error callback the audit log was given
	syncs    int           // the syncs run so far
	stop     chan struct{} // closed to end the audit writer
	wg       sync.WaitGroup
}

// IndexSync returns w as the sync and a sidecar that closes without an
// error.
func (w *watchIndex) IndexSync(context.Context, Config, string, bool) (func(indexapp.Observer) IndexSyncer, io.Closer, error) {
	return func(indexapp.Observer) IndexSyncer { return w }, io.NopCloser(nil), nil
}

// Sync counts the sync, tells the test, and reports one commit applied.
func (w *watchIndex) Sync(context.Context, indexapp.SyncOptions) (indexapp.SyncResult, error) {
	w.syncs++
	if w.onSync != nil {
		w.onSync(w.syncs)
	}
	return indexapp.SyncResult{Commits: 1, TxsApplied: 1, LastCommit: "c1"}, nil
}

// ServeMetrics keeps the error callback and serves nothing.
func (w *watchIndex) ServeMetrics(_ context.Context, addr string, _ bool, onError func(error)) (indexapp.Observer, string, func() error, error) {
	w.metrics = onError
	return indexapp.NewCombinedObserver(), addr, func() error { return nil }, nil
}

// OpenAuditLog keeps the error callback and starts a goroutine that writes
// one record after the other to stdout until the log is closed, as the
// flusher of the audit log does.
func (w *watchIndex) OpenAuditLog(_ context.Context, _ string, stdout io.Writer, _ time.Duration, onError func(error)) (indexapp.Observer, io.Closer, error) {
	w.audit = onError
	w.stop = make(chan struct{})
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		for {
			select {
			case <-w.stop:
				return
			default:
				_, _ = io.WriteString(stdout, "AUDIT RECORD\n")
			}
		}
	}()
	return indexapp.NewCombinedObserver(), watchAuditLog{w}, nil
}

// watchAuditLog is the audit log of a watchIndex, to close.
type watchAuditLog struct{ index *watchIndex }

// Close ends the writer, waits for it, and returns closeErr.
func (l watchAuditLog) Close() error {
	close(l.index.stop)
	l.index.wg.Wait()
	return l.index.closeErr
}

// watchRun runs `index watch` with args on index, through invoke, until ctx
// ends or the watch does, and returns its exit code and what it wrote to
// stdout, a buffer without a lock of its own, and to stderr.
func watchRun(t *testing.T, ctx context.Context, index *watchIndex, args ...string) (int, string, string) {
	t.Helper()
	isolateCLIEnv(t)
	stderr := &serveLogBuffer{}
	args = append([]string{"--repo", filepath.Join(t.TempDir(), "repo"), "index", "watch", "--db", "index.db"}, args...)
	run := invoke(ctx, invocation{Args: args, Stderr: stderr, Deps: Deps{Repo: portsRepo{}, Index: index, Logging: plainLogging{}}})
	return run.Code, run.Stdout, stderr.String()
}

// TestIndexWatchSharesOneLockedStdoutWithTheAuditLog checks that the result
// of every sync and the records of an audit log on stdout (--audit-log -)
// take turns on one stream: no record lands inside a result, and, under the
// race detector, the two goroutines never write the stream of the command
// at once. Before, the command wrote its stdout line by line while the
// flusher of the audit log wrote the same stream from its goroutine, with
// no lock between them.
func TestIndexWatchSharesOneLockedStdoutWithTheAuditLog(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	index := &watchIndex{onSync: func(n int) {
		if n == 40 {
			cancel()
		}
	}}
	code, stdout, stderr := watchRun(t, ctx, index, "--interval", "1ms", "--audit-log", "-")
	if code != 0 || stderr != "" {
		t.Fatalf("index watch: exit %d, stderr %q", code, stderr)
	}
	result := "Status: applied\nFetched: false\nCommits: 1\nTxs Applied: 1\nDocs Upserted: 0\nDocs Deleted: 0\nCollections: 0\nLast Commit: c1\n"
	records := strings.ReplaceAll(stdout, result, "")
	torn := strings.ReplaceAll(records, "AUDIT RECORD\n", "")
	if results := strings.Count(stdout, result); results < 39 || torn != "" || records == "" {
		t.Fatalf("stdout holds %d whole result(s) and %d byte(s) of audit records, and beside them %q; want every result and every record whole", results, len(records), torn)
	}
}

// TestIndexWatchPrintsTheErrorOfClosingItsAuditLog checks that an audit log
// that cannot be closed (its last flush failed) is reported on stderr when
// the watch ends. Before, the error was dropped.
func TestIndexWatchPrintsTheErrorOfClosingItsAuditLog(t *testing.T) {
	index := &watchIndex{closeErr: errors.New("flush audit log: no space left on device")}
	code, _, stderr := watchRun(t, context.Background(), index, "--once", "--quiet", "--audit-log", "audit.jsonl")
	if want := "audit log error: flush audit log: no space left on device\n"; code != 0 || stderr != want {
		t.Fatalf("index watch whose audit log does not close: exit %d, stderr %q; want exit 0 and %q", code, stderr, want)
	}
}

// TestIndexWatchReportsAMetricsFailureFromItsLoop checks how a failure of
// the metrics server reaches the user: the server reports it from its own
// goroutine, at any time, and the watch prints it from the goroutine of its
// loop, between two syncs or when it ends, never from the callback, which
// may run while the spinner draws on the same stream. Before, the callback
// wrote to stderr itself.
func TestIndexWatchReportsAMetricsFailureFromItsLoop(t *testing.T) {
	index := &watchIndex{}
	var during string
	stderrSoFar := func() string { return "" }
	index.onSync = func(n int) {
		if n == 1 {
			index.metrics(errors.New("accept tcp 127.0.0.1:9090: use of closed network connection"))
			index.metrics(errors.New("a second failure, which is dropped"))
			during = stderrSoFar()
		}
	}
	isolateCLIEnv(t)
	stderr := &serveLogBuffer{}
	stderrSoFar = stderr.String
	code := runInvocation(context.Background(), invocation{
		Args:   []string{"--repo", filepath.Join(t.TempDir(), "repo"), "index", "watch", "--db", "index.db", "--once", "--quiet", "--metrics-addr", "127.0.0.1:0"},
		Stdout: io.Discard, Stderr: stderr, Deps: Deps{Repo: portsRepo{}, Index: index, Logging: plainLogging{}},
	}).Code
	if during != "" {
		t.Errorf("the callback of the metrics server wrote %q to stderr itself; want it to leave the report to the loop", during)
	}
	if want := "metrics server error: accept tcp 127.0.0.1:9090: use of closed network connection\n"; code != 0 || stderr.String() != want {
		t.Fatalf("index watch whose metrics server failed: exit %d, stderr %q; want exit 0 and %q", code, stderr.String(), want)
	}
}

// TestIndexWatchReportsAFailedAuditFlushFromItsLoop checks how a flush of
// the audit log that fails while the watch runs reaches the user. The log
// reports it from the goroutine that flushed, a tick of its flusher or a
// sync, at any time; the watch prints it from the goroutine of its loop, as
// "audit log error: <cause>", the line the error of closing the log gets,
// and prints a failure that repeats once: a destination that stays full
// fails every tick the same way. A failure that reads otherwise is
// reported, and so is the error of the close, whatever was said before.
// Before, the log was given no callback: a flush that failed on a tick lost
// its records and nothing was printed.
func TestIndexWatchReportsAFailedAuditFlushFromItsLoop(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	full := errors.New("write audit.jsonl: no space left on device")
	index := &watchIndex{closeErr: full}
	var during string
	stderrSoFar := func() string { return "" }
	index.onSync = func(n int) {
		switch n {
		case 1:
			index.audit(full)
			index.audit(errors.New("a second failure before the loop looks, which is dropped"))
			during = stderrSoFar()
		case 2, 3:
			index.audit(full) // the same failure, a tick later
		case 4:
			index.audit(errors.New("write audit.jsonl: input/output error"))
		case 5:
			index.audit(full) // after another one: reported again
			cancel()
		}
	}
	isolateCLIEnv(t)
	stderr := &serveLogBuffer{}
	stderrSoFar = stderr.String
	code := runInvocation(ctx, invocation{
		Args:   []string{"--repo", filepath.Join(t.TempDir(), "repo"), "index", "watch", "--db", "index.db", "--interval", "1ms", "--quiet", "--audit-log", "audit.jsonl"},
		Stdout: io.Discard, Stderr: stderr, Deps: Deps{Repo: portsRepo{}, Index: index, Logging: plainLogging{}},
	}).Code
	if during != "" {
		t.Errorf("the callback of the audit log wrote %q to stderr itself; want it to leave the report to the loop", during)
	}
	want := "audit log error: write audit.jsonl: no space left on device\n" + // sync 1, said before sync 2
		"audit log error: write audit.jsonl: input/output error\n" + // sync 4
		"audit log error: write audit.jsonl: no space left on device\n" + // sync 5, said when the loop ended
		"audit log error: write audit.jsonl: no space left on device\n" // the close
	if code != 0 || stderr.String() != want {
		t.Fatalf("index watch whose audit log failed to flush: exit %d, stderr %q; want exit 0 and %q", code, stderr.String(), want)
	}
}

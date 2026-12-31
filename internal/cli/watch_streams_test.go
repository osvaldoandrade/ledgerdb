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

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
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
	sidecar  io.Closer     // the sidecar of IndexSync; nil closes without an error
	sleeper  chain.Sleeper // the sleeper of the watch; nil is the timer of a process
	onSync   func(n int)   // called by every sync with its number, from 1
	metrics  func(error)   // the error callback the metrics server was given
	audit    func(error)   // the error callback the audit log was given
	syncs    int           // the syncs run so far
	stop     chan struct{} // closed to end the audit writer
	wg       sync.WaitGroup
}

// IndexSync returns w as the sync and its sidecar, which closes without an
// error unless the test gave it one that does not.
func (w *watchIndex) IndexSync(context.Context, Config, string, bool) (Sidecar, error) {
	sidecar := w.sidecar
	if sidecar == nil {
		sidecar = io.NopCloser(nil)
	}
	return Sidecar{New: func(indexapp.Observer) IndexSyncer { return w }, Closer: sidecar}, nil
}

// Sleeper returns the sleeper of the test, or the timer of a process, as the
// composition root does.
func (w *watchIndex) Sleeper() chain.Sleeper {
	if w.sleeper != nil {
		return w.sleeper
	}
	return chain.Timer{}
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
func (w *watchIndex) ServeMetrics(_ context.Context, addr string, _ bool, onError func(error)) (MetricsServer, error) {
	w.metrics = onError
	return MetricsServer{Observer: indexapp.NewCombinedObserver(), Addr: addr, Stop: func() error { return nil }}, nil
}

// OpenAuditLog keeps the error callback and starts a goroutine that writes
// one record after the other to stdout until the log is closed, as the
// flusher of the audit log does.
func (w *watchIndex) OpenAuditLog(_ context.Context, opts AuditLogOptions) (AuditLog, error) {
	stdout := opts.Stdout
	w.audit = opts.OnError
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
	return AuditLog{Observer: indexapp.NewCombinedObserver(), Closer: watchAuditLog{w}}, nil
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
	stderr := &serveLogBuffer{}
	args = append([]string{"--repo", filepath.Join(t.TempDir(), "repo"), "index", "watch", "--db", "index.db"}, args...)
	run := invoke(ctx, invocation{Args: args, Stderr: stderr, Deps: Deps{Repo: portsRepo{}, Index: index}})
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
	stderr := &serveLogBuffer{}
	stderrSoFar = stderr.String
	code := runInvocation(context.Background(), invocation{
		Env: noEnv, Args: []string{"--repo", filepath.Join(t.TempDir(), "repo"), "index", "watch", "--db", "index.db", "--once", "--quiet", "--metrics-addr", "127.0.0.1:0"},
		Stdout: io.Discard, Stderr: stderr, Deps: Deps{Repo: portsRepo{}, Index: index},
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
	stderr := &serveLogBuffer{}
	stderrSoFar = stderr.String
	code := runInvocation(ctx, invocation{
		Env: noEnv, Args: []string{"--repo", filepath.Join(t.TempDir(), "repo"), "index", "watch", "--db", "index.db", "--interval", "1ms", "--quiet", "--audit-log", "audit.jsonl"},
		Stdout: io.Discard, Stderr: stderr, Deps: Deps{Repo: portsRepo{}, Index: index},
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

// TestIndexWatchWaitsThroughTheSleeperOfItsProcess checks whose timer the
// loop of index watch waits on: the sleeper the composition root hands the
// command (Index.Sleeper), asked for the interval of the watch after a
// sync that succeeded, with the jitter drawn from it too. Before, the
// command handed its loop none, and the use case fell back to a timer of
// its own: this watch, whose interval is an hour, would wait the hour.
func TestIndexWatchWaitsThroughTheSleeperOfItsProcess(t *testing.T) {
	var waits []time.Duration
	var draws []int64
	index := &watchIndex{sleeper: &fakes.Sleeper{
		Wait: func(ctx context.Context, d time.Duration) error {
			waits = append(waits, d)
			if len(waits) == 2 {
				return context.Canceled // the wait a signal would end
			}
			return nil
		},
		Draw: func(n int64) int64 {
			draws = append(draws, n)
			return int64(time.Second)
		},
	}}
	code, _, stderr := watchRun(t, context.Background(), index, "--interval", "1h", "--jitter", "1m", "--quiet")
	if code != 0 || stderr != "" {
		t.Fatalf("index watch: exit %d, stderr %q; want it to end with its second wait, without an error", code, stderr)
	}
	want := time.Hour + time.Second
	if len(waits) != 2 || waits[0] != want || waits[1] != want || index.syncs != 2 {
		t.Errorf("the watch waited %v through the sleeper of its process after %d sync(s); want two waits of %v, the interval and the jitter drawn, after two syncs", waits, index.syncs, want)
	}
	if len(draws) != 2 || draws[0] != int64(time.Minute) {
		t.Errorf("the jitter was drawn %v through the sleeper; want one draw below a minute for every wait", draws)
	}
}

// failingCloser is a sidecar that does not close.
type failingCloser struct{ err error }

// Close fails with the error of the closer.
func (c failingCloser) Close() error { return c.err }

// TestIndexCommandsReportASidecarThatDoesNotClose checks that the error of
// closing the sidecar is the error of the command that synced it: index
// sync prints no result and fails with it, where it reported a success, and
// index watch, which a sync limit or a signal ends, fails with it too.
// Before, both dropped it.
func TestIndexCommandsReportASidecarThatDoesNotClose(t *testing.T) {
	closeErr := errors.New("close sqlite index: disk full")
	repo := filepath.Join(t.TempDir(), "repo")
	for _, args := range [][]string{
		{"index", "sync", "--db", "index.db"},
		{"index", "watch", "--db", "index.db", "--once"},
	} {
		index := &watchIndex{sidecar: failingCloser{err: closeErr}}
		run := invoke(context.Background(), invocation{Args: append([]string{"--repo", repo}, args...), Deps: Deps{Repo: portsRepo{}, Index: index}})
		if run.Code != ExitInternal || !errors.Is(run.Err, closeErr) || !strings.Contains(run.Stderr, closeErr.Error()) || index.syncs != 1 {
			t.Errorf("%q with a sidecar that does not close: exit %d, error %v, stderr %q after %d sync(s); want the error of the close, exit 1", args, run.Code, run.Err, run.Stderr, index.syncs)
		}
		if args[1] == "sync" && run.Stdout != "" {
			t.Errorf("index sync printed a result for a sync whose sidecar did not close: %q", run.Stdout)
		}
	}
}

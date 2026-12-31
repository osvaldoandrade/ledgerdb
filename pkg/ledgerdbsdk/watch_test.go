package ledgerdbsdk

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// watchTestTimeout bounds every wait of the watch tests for something that
// must happen: a minute, as the waits of internal/testutil, so that a
// machine busy with other work does not fail a test, while a loop that
// blocks still fails its own test long before the go test timeout.
const watchTestTimeout = time.Minute

// watchDefectWindow is how long a test that checks that something does NOT
// happen (a stopper that returns while its loop still runs, a Close that
// returns before the sidecar is closed) gives it to happen. No length of it
// can fail an implementation that is right; it only bounds how long one
// that is wrong has to show.
const watchDefectWindow = 200 * time.Millisecond

// openWatchTestClient returns a client opened with Open, sidecar open and no
// watch running, on a new sharded/append repository without remote, whose
// watch syncs every millisecond and reports every sync. The caller closes
// it: some tests check Close itself. It fails the test when Open fails.
//
// Time: O(1) | Space: O(1): a fixed set of files, and the sidecar's.
func openWatchTestClient(t *testing.T) *Client {
	t.Helper()
	repoPath := newFormatTestRepo(t, domain.StreamLayoutSharded, domain.HistoryModeAppend)
	cfg := offlineTestConfig(repoPath)
	cfg.Index.Interval = time.Millisecond
	cfg.Index.OnlyChanges = false // every sync emits a result
	cfg.Index.EmitResults = true
	client, err := Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return client
}

// watchReturnsWithin runs fn on a goroutine of its own and returns its
// error, or fails the test with t.Fatalf, naming what, when fn has not
// returned within watchTestTimeout: a blocked watch then fails the test
// instead of hanging it. A goroutine that never returns is left behind,
// which only happens in a test that has already failed.
func watchReturnsWithin(t *testing.T, what string, fn func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- fn() }()
	select {
	case err := <-done:
		return err
	case <-time.After(watchTestTimeout):
		t.Fatalf("%s did not return within %s (watch loop blocked)", what, watchTestTimeout)
		return nil
	}
}

// watchReceive receives one value from ch and returns it with true, or the
// zero value and false once ch is closed, and fails the test with t.Fatalf,
// naming what, when neither happened within watchTestTimeout: a channel the
// loop never feeds nor closes then fails the test instead of hanging it.
// Why not testutil.Receive: the watch tests assert whether a channel was
// closed or still held a value, which that helper does not tell apart.
func watchReceive[T any](t *testing.T, what string, ch <-chan T) (value T, open bool) {
	t.Helper()
	select {
	case value, open = <-ch:
	case <-time.After(watchTestTimeout):
		t.Fatalf("%s did not come within %s", what, watchTestTimeout)
	}
	return value, open
}

// TestCloseWithUnreadWatchResultsReturnsPromptly reproduces the bug fixed in
// #129 (the Go SDK index watch): nobody reads WatchResults, so the loop used
// to block forever on its second send, and Close (StopIndexWatch) then
// waited for it forever. Close must return within the timeout and close the
// channels, so a consumer ranging over them ends.
func TestCloseWithUnreadWatchResultsReturnsPromptly(t *testing.T) {
	client := openWatchTestClient(t)
	if err := client.StartIndexWatch(context.Background()); err != nil {
		t.Fatalf("StartIndexWatch: %v", err)
	}
	results := client.WatchResults()
	testutil.WaitFor(t, "the first result of the watch", func() bool { return len(results) > 0 })
	// The loop must have tried to report again into the full channel before
	// Close: a document written now reaches the sidecar only through a sync
	// that follows the unread result, and that sync reports. If it never
	// gets there the loop is stuck, which is the defect, and Close below is
	// what reports it.
	ctx := context.Background()
	if _, err := client.Put(ctx, "users", "late", []byte(`{"late":true}`)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	for deadline := time.Now().Add(watchTestTimeout); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		if _, err := client.GetIndexed(ctx, "users", "late"); err == nil {
			break
		}
	}

	if err := watchReturnsWithin(t, "Close", client.Close); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// The channels are closed once the loop is gone, so ranging consumers end.
	drained := watchReturnsWithin(t, "the end of WatchResults after Close", func() error {
		for range results {
		}
		return nil
	})
	if drained != nil {
		t.Fatal(drained)
	}
}

// TestStopIndexWatchIsIdempotentAndRestartable checks, three times over,
// that a second StartIndexWatch fails with ErrWatchRunning while a watch
// runs, that StopIndexWatch returns promptly and can be called twice, and
// that a stopped watch can be started again.
func TestStopIndexWatchIsIdempotentAndRestartable(t *testing.T) {
	client := openWatchTestClient(t)
	defer func() { _ = client.Close() }()

	for i := 0; i < 3; i++ {
		if err := client.StartIndexWatch(context.Background()); err != nil {
			t.Fatalf("StartIndexWatch #%d: %v", i, err)
		}
		if err := client.StartIndexWatch(context.Background()); !errors.Is(err, ErrWatchRunning) {
			t.Fatalf("expected ErrWatchRunning, got %v", err)
		}
		if err := watchReturnsWithin(t, "StopIndexWatch", client.StopIndexWatch); err != nil {
			t.Fatalf("StopIndexWatch: %v", err)
		}
		if err := watchReturnsWithin(t, "second StopIndexWatch", client.StopIndexWatch); err != nil {
			t.Fatalf("second StopIndexWatch: %v", err)
		}
	}
}

// TestStartIndexWatchAfterParentContextCanceled checks that a watch whose
// parent context was canceled is over: its channels close, and starting a
// new one must not report ErrWatchRunning.
func TestStartIndexWatchAfterParentContextCanceled(t *testing.T) {
	client := openWatchTestClient(t)
	defer func() { _ = client.Close() }()

	ctx, cancel := context.WithCancel(context.Background())
	if err := client.StartIndexWatch(ctx); err != nil {
		t.Fatalf("StartIndexWatch: %v", err)
	}
	results := client.WatchResults()
	cancel()
	drained := watchReturnsWithin(t, "watch shutdown after cancel", func() error {
		for range results {
		}
		return nil
	})
	if drained != nil {
		t.Fatal(drained)
	}
	if err := client.StartIndexWatch(context.Background()); err != nil {
		t.Fatalf("restart after parent cancel: %v", err)
	}
}

// TestConcurrentWatchControlIsRaceFree runs StartIndexWatch, WatchResults,
// WatchErrors and StopIndexWatch from eight goroutines at once, five times
// each, then Close: under -race it fails on an unguarded access to the
// watch, and without it on a deadlock between the client's two locks.
func TestConcurrentWatchControlIsRaceFree(t *testing.T) {
	client := openWatchTestClient(t)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 5; j++ {
				_ = client.StartIndexWatch(context.Background())
				_ = client.WatchResults()
				_ = client.WatchErrors()
				_ = client.StopIndexWatch()
			}
		}()
	}
	if err := watchReturnsWithin(t, "concurrent start/stop", func() error { wg.Wait(); return nil }); err != nil {
		t.Fatal(err)
	}
	if err := watchReturnsWithin(t, "Close", client.Close); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestCloseLeavesNoWatchBehind races Close against StartIndexWatch, forty
// times on one client whose sidecar is opened again for each round.
// Whichever comes first, once both have returned no watch may be left: the
// start that follows must find the sidecar closed (ErrIndexNotOpen), not a
// watch running (ErrWatchRunning), and there is no channel to read.
//
// A Close that stopped the watch first and took the sidecar afterwards left
// a gap in which a start still found the sidecar: its watch was neither
// stopped nor seen by Close, and went on syncing a closed database (38 of
// 40 closes in the review that reported it).
func TestCloseLeavesNoWatchBehind(t *testing.T) {
	client := openWatchTestClient(t)
	defer func() { _ = client.Close() }()
	ctx := context.Background()

	for round := 0; round < 40; round++ {
		if err := client.OpenIndex(ctx); err != nil {
			t.Fatalf("round %d: OpenIndex: %v", round, err)
		}
		begin := make(chan struct{})
		var closeErr error
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-begin
			_ = client.StartIndexWatch(ctx) // starts a watch, or finds the sidecar closed
		}()
		go func() {
			defer wg.Done()
			<-begin
			closeErr = client.Close()
		}()
		close(begin)
		if err := watchReturnsWithin(t, "Close racing StartIndexWatch", func() error { wg.Wait(); return closeErr }); err != nil {
			t.Fatalf("round %d: Close: %v", round, err)
		}

		if err := client.StartIndexWatch(ctx); err != ErrIndexNotOpen {
			t.Fatalf("round %d: StartIndexWatch after Close = %v, want ErrIndexNotOpen: a watch outlived Close", round, err)
		}
		if results, errs := client.WatchResults(), client.WatchErrors(); results != nil || errs != nil {
			t.Fatalf("round %d: the client still has a watch after Close", round)
		}
	}
}

// TestEveryStopperWaitsForTheEndOfTheLoop stops one watch from four
// goroutines at once, three StopIndexWatch and one Close, while its sync
// takes its time to end after the cancellation, as a sync in the middle of
// a SQLite transaction does. None of them may return before the loop has
// ended, and while they wait no second loop may start next to it. Once the
// sync ends they all return, and the watch is gone.
//
// A stopper that took the watch off the client before waiting left the
// others nothing to wait for: they returned at once, with the loop still
// running, and a start then ran a second loop on the same sidecar.
func TestEveryStopperWaitsForTheEndOfTheLoop(t *testing.T) {
	client := openWatchTestClient(t)

	// The watch of the client, as StartIndexWatch makes it, around a sync
	// the test controls: it lasts until the test releases it, also after
	// its context has ended.
	release := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	w := newWatchState(cancel)
	schedule := watchLoopConfig{interval: time.Millisecond}
	go w.run(ctx, schedule.loop(func(ctx context.Context) (indexapp.SyncResult, error) {
		<-ctx.Done()
		<-release
		return indexapp.SyncResult{}, ctx.Err()
	}), schedule.emit, schedule.onlyChanges)
	client.watchMu.Lock()
	client.watch = w
	client.watchMu.Unlock()

	stoppers := []func() error{client.StopIndexWatch, client.StopIndexWatch, client.Close, client.StopIndexWatch}
	started, returned := make(chan struct{}, len(stoppers)), make(chan int, len(stoppers))
	for i, stop := range stoppers {
		go func() {
			started <- struct{}{}
			_ = stop()
			returned <- i
		}()
	}
	for range stoppers {
		testutil.Receive(t, "a stopper to start", started)
	}
	select {
	case <-ctx.Done(): // a stopper has canceled the loop: the watch is stopping
	case <-time.After(watchTestTimeout):
		close(release)
		t.Fatal("no stopper canceled the watch")
	}
	if err := client.StartIndexWatch(context.Background()); !errors.Is(err, ErrWatchRunning) {
		close(release)
		t.Fatalf("StartIndexWatch while the watch is stopping = %v, want ErrWatchRunning: its loop has not ended", err)
	}
	select {
	case i := <-returned:
		close(release)
		t.Fatalf("stopper %d returned while the loop of the watch was still running", i)
	case <-time.After(watchDefectWindow):
	}

	close(release)
	for range stoppers {
		select {
		case <-returned:
		case <-time.After(watchTestTimeout):
			t.Fatal("a stopper did not return after the loop ended")
		}
	}
	select {
	case <-w.done:
	default:
		t.Fatal("the stoppers returned before the loop ended")
	}
	if results := client.WatchResults(); results != nil {
		t.Fatal("the client still has the watch after it was stopped")
	}
}

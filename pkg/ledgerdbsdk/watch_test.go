package ledgerdbsdk

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// watchTestTimeout bounds every wait of the watch tests: long enough for a
// loaded machine, short enough that a loop that blocks fails its test
// instead of hanging until the go test timeout.
const watchTestTimeout = 5 * time.Second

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
	deadline := time.Now().Add(watchTestTimeout)
	for len(results) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("watch never produced a result")
		}
		time.Sleep(time.Millisecond)
	}
	// Give the loop time to attempt more sends into the full channel.
	time.Sleep(50 * time.Millisecond)

	if err := watchReturnsWithin(t, "Close", client.Close); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// The channels are closed once the loop is gone, so ranging consumers end.
	for range results {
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

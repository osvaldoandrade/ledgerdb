package ledgerdbsdk

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// TestCloseWhileOtherClientsWrite closes clients, over and over, while four
// other clients of the process write, each to a repository of its own. It
// is the reproduction of the review that found the defect: every write
// schedules a pack compaction on the runtime the clients share, and Close
// waited for all of them on a sync.WaitGroup, which may not be waited on
// while a write adds to it from zero. The process panicked ("sync:
// WaitGroup is reused before previous Wait has returned"). Close now waits
// for the compaction of its own repository only, on a condition a write
// cannot break.
func TestCloseWhileOtherClientsWrite(t *testing.T) {
	const writers, writes = 4, 150
	ctx := context.Background()
	closing := newFormatTestClient(t, offlineTestConfig(newFormatTestRepo(t, domain.StreamLayoutSharded, domain.HistoryModeAppend)))
	putFormatTestDocs(t, closing, "users", "seed")

	stop := make(chan struct{})
	var closers sync.WaitGroup
	for i := 0; i < 2; i++ {
		closers.Add(1)
		go func() {
			defer closers.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_ = closing.Close()
				}
			}
		}()
	}

	errs := make(chan error, writers)
	for w := 0; w < writers; w++ {
		cfg := offlineTestConfig(newFormatTestRepo(t, domain.StreamLayoutSharded, domain.HistoryModeAppend))
		cfg.Durability = DurabilityRelaxed
		client := newFormatTestClient(t, cfg)
		go func() {
			for i := 0; i < writes; i++ {
				if _, err := client.Put(ctx, "users", fmt.Sprintf("u%d", i%5), []byte(fmt.Sprintf(`{"n":%d}`, i))); err != nil {
					errs <- fmt.Errorf("writer %d, write %d: %w", w, i, err)
					return
				}
			}
			errs <- client.Close()
		}()
	}
	for w := 0; w < writers; w++ {
		if err := <-errs; err != nil {
			t.Error(err)
		}
	}
	close(stop)
	closers.Wait()
	process().Git.WaitBackgroundCompaction()
}

// TestConcurrentCloseReturnsAfterTheSidecarIsClosed calls Close twice at
// once, twenty times over, on a client whose watch takes its time to end.
// Whichever call comes second finds the sidecar already taken by the first,
// and used to return as soon as the watch had ended, while the first was
// still closing the sidecar: a caller that then removed the sidecar file, or
// opened it again, raced that close. No Close may return while a sidecar
// another Close took is still open.
func TestConcurrentCloseReturnsAfterTheSidecarIsClosed(t *testing.T) {
	client := openWatchTestClient(t)
	defer func() { _ = client.Close() }()
	ctx := context.Background()

	for round := 0; round < 20; round++ {
		if err := client.OpenIndex(ctx); err != nil {
			t.Fatalf("round %d: OpenIndex: %v", round, err)
		}
		db, err := client.DB()
		if err != nil {
			t.Fatalf("round %d: DB: %v", round, err)
		}
		// A watch whose sync ends only when the test says so, also after its
		// context has ended: both calls wait for it.
		release := make(chan struct{})
		watchCtx, cancel := context.WithCancel(ctx)
		w := newWatchState(cancel)
		schedule := watchLoopConfig{interval: time.Millisecond}
		go w.run(watchCtx, schedule.loop(func(ctx context.Context) (indexapp.SyncResult, error) {
			<-ctx.Done()
			<-release
			return indexapp.SyncResult{}, ctx.Err()
		}), schedule.emit, schedule.onlyChanges)
		client.watchMu.Lock()
		client.watch = w
		client.watchMu.Unlock()

		// Each call reports whether the sidecar still answered when it
		// returned.
		open := make(chan bool, 2)
		for i := 0; i < 2; i++ {
			go func() {
				_ = client.Close()
				open <- db.PingContext(ctx) == nil
			}()
		}
		select {
		case <-watchCtx.Done(): // a Close is stopping the watch
		case <-time.After(watchTestTimeout):
			close(release)
			t.Fatalf("round %d: no Close stopped the watch", round)
		}
		time.Sleep(10 * time.Millisecond) // let the other call get as far as it can
		close(release)
		for i := 0; i < 2; i++ {
			select {
			case stillOpen := <-open:
				if stillOpen {
					t.Fatalf("round %d: a Close returned while the sidecar was still open", round)
				}
			case <-time.After(watchTestTimeout):
				t.Fatalf("round %d: a Close did not return", round)
			}
		}
	}
}

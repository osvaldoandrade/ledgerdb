package ledgerdbsdk

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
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
		if err := testutil.Receive(t, "the end of a writer", errs); err != nil {
			t.Error(err)
		}
	}
	close(stop)
	settled := make(chan struct{})
	go func() {
		defer close(settled)
		closers.Wait()
		process().Git.WaitBackgroundCompaction()
	}()
	testutil.Receive(t, "the closers and the compactions of the process", settled)
}

// TestCloseWhileItsOwnClientWrites closes a client, over and over, while two
// goroutines write through that same client, each to documents of its own.
// Close waits for the pack compaction of the repository of its client, and
// here the writes that schedule those compactions never pause: every Close
// must still return, without an error (the sidecar was never opened), every
// write must succeed, since only the sidecar and the watch close, and every
// document must read back with what its writer wrote last. Under -race it
// also fails on an unguarded access between Close and the writes.
//
// TestCloseWhileOtherClientsWrite covers the clients of other repositories;
// a client that closes while its own writes run waits on the one registry
// entry those writes keep adding to, which is where a wait can go wrong.
func TestCloseWhileItsOwnClientWrites(t *testing.T) {
	const writers, writes, docs = 2, 30, 5 // 60 writes: the packs cross the compaction threshold twice
	ctx := context.Background()
	cfg := offlineTestConfig(newFormatTestRepo(t, domain.StreamLayoutSharded, domain.HistoryModeAppend))
	cfg.Durability = DurabilityRelaxed
	client := newFormatTestClient(t, cfg)

	stop := make(chan struct{})
	halt := sync.OnceFunc(func() { close(stop) })
	defer halt() // also when a wait below fails the test, or the closer would spin on
	closed := make(chan error, 1)
	go func() {
		for {
			select {
			case <-stop:
				closed <- nil
				return
			default:
			}
			if err := client.Close(); err != nil {
				closed <- err
				return
			}
		}
	}()
	errs := make(chan error, writers)
	for w := range writers {
		go func() {
			for i := range writes {
				if _, err := client.Put(ctx, "users", fmt.Sprintf("w%d-%d", w, i%docs), []byte(fmt.Sprintf(`{"n":%d}`, i))); err != nil {
					errs <- fmt.Errorf("writer %d, write %d: %w", w, i, err)
					return
				}
			}
			errs <- nil
		}()
	}
	for range writers {
		if err := testutil.Receive(t, "the end of a writer", errs); err != nil {
			t.Error(err)
		}
	}
	halt()
	if err := testutil.Receive(t, "the end of the goroutine that closes", closed); err != nil {
		t.Errorf("Close while the client writes: %v", err)
	}

	for w := range writers {
		for doc := range docs {
			id, want := fmt.Sprintf("w%d-%d", w, doc), fmt.Sprintf(`{"n":%d}`, writes-docs+doc)
			if got, err := client.Get(ctx, "users", id); err != nil || string(got.Payload) != want {
				t.Errorf("Get users/%s = %s, %v; want %s", id, got.Payload, err, want)
			}
		}
	}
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
		started, open := make(chan struct{}, 2), make(chan bool, 2)
		for i := 0; i < 2; i++ {
			go func() {
				started <- struct{}{}
				_ = client.Close()
				open <- db.PingContext(ctx) == nil
			}()
		}
		for i := 0; i < 2; i++ {
			testutil.Receive(t, "a Close call to start", started)
		}
		select {
		case <-watchCtx.Done(): // a Close is stopping the watch
		case <-time.After(watchTestTimeout):
			close(release)
			t.Fatalf("round %d: no Close stopped the watch", round)
		}
		// Both calls have started; the other one gets as far as it can. A
		// longer or a shorter pause cannot fail a Close that is right.
		time.Sleep(10 * time.Millisecond)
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

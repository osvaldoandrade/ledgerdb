package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// TestPutTxConcurrentCAS checks the compare-and-swap of a stream head
// between processes: two writers, each as a process of its own
// (simulateIndependentProcesses), patch one document from the same parent at
// once; exactly one succeeds and the other fails with domain.ErrHeadChanged.
// Without it both patches would land and the document's chain would fork
// silently.
func TestPutTxConcurrentCAS(t *testing.T) {
	simulateIndependentProcesses(t, testRuntime)
	ctx := context.Background()
	repoDir := t.TempDir()
	store := NewStore(repoDir)
	if err := store.Init(ctx); err != nil {
		t.Fatalf("Init returned error: %v", err)
	}

	streamPath, parentHash, _ := writeTx(t, ctx, store, domain.Transaction{
		TxID:       "01HBASE",
		Timestamp:  1,
		Collection: "users",
		DocID:      "doc1",
		Op:         domain.TxOpPut,
		Snapshot:   []byte(`{"a":1}`),
	})

	tx1 := domain.Transaction{
		TxID:       "01HCAS1",
		Timestamp:  2,
		Collection: "users",
		DocID:      "doc1",
		Op:         domain.TxOpPatch,
		Patch:      []byte(`[{"op":"replace","path":"/a","value":2}]`),
		ParentHash: parentHash,
	}
	tx2 := domain.Transaction{
		TxID:       "01HCAS2",
		Timestamp:  3,
		Collection: "users",
		DocID:      "doc1",
		Op:         domain.TxOpPatch,
		Patch:      []byte(`[{"op":"replace","path":"/a","value":3}]`),
		ParentHash: parentHash,
	}

	write1 := buildTxWrite(t, streamPath, tx1)
	write2 := buildTxWrite(t, streamPath, tx2)

	results := make(chan error, 2)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, err := store.PutTx(ctx, write1)
		results <- err
	}()
	go func() {
		defer wg.Done()
		_, err := store.PutTx(ctx, write2)
		results <- err
	}()
	testutil.WaitGroup(t, "the two writers", &wg)
	close(results)

	var success, headChanged int
	for err := range results {
		if err == nil {
			success++
			continue
		}
		if errors.Is(err, domain.ErrHeadChanged) {
			headChanged++
			continue
		}
		t.Fatalf("unexpected error: %v", err)
	}

	if success != 1 || headChanged != 1 {
		t.Fatalf("expected 1 success and 1 ErrHeadChanged, got success=%d headChanged=%d", success, headChanged)
	}
}

// cascadeRetryCounter aggregates CAS retry telemetry across concurrent
// writers. Each call of the casRetry hook of the test runtime records the
// retry attempt (0-indexed) so callers can derive both the total
// retry count and the per-attempt distribution.
//
// Concurrency: safe for concurrent use: the buckets are atomic counters, one
// per attempt.
type cascadeRetryCounter struct {
	buckets [casMaxRetries]atomic.Int64
}

// record counts one lost compare-and-swap at attempt (from 0); an attempt
// outside the buckets is dropped.
func (c *cascadeRetryCounter) record(attempt int) {
	if attempt < 0 || attempt >= len(c.buckets) {
		return
	}
	c.buckets[attempt].Add(1)
}

// total returns the number of retries recorded so far, over every attempt.
//
// Time: O(r) | Space: O(1), where r is casMaxRetries (five buckets).
func (c *cascadeRetryCounter) total() int64 {
	var sum int64
	for i := range c.buckets {
		sum += c.buckets[i].Load()
	}
	return sum
}

// snapshot returns the per-attempt retry counts as a fixed-size slice
// where index N holds the number of failed CAS attempts at retry level N.
// Each bucket is read atomically, not all of them at once.
//
// Time: O(r) | Space: O(r), where r is casMaxRetries.
func (c *cascadeRetryCounter) snapshot() [casMaxRetries]int64 {
	var out [casMaxRetries]int64
	for i := range c.buckets {
		out[i] = c.buckets[i].Load()
	}
	return out
}

// installRetryHook wires the casRetry hook of the test runtime to the
// provided counter for the lifetime of the test and restores the previous
// hook on cleanup. A later call in the same test replaces the hook (the ramp
// installs a fresh counter per phase).
//
// Requires: no write of testRuntime runs while it sets the hook (a plain
// field).
func installRetryHook(t testing.TB, c *cascadeRetryCounter) {
	t.Helper()
	prev := testRuntime.hooks.casRetry
	testRuntime.hooks.casRetry = func(attempt int) { c.record(attempt) }
	t.Cleanup(func() { testRuntime.hooks.casRetry = prev })
}

// TestCASRetryDistribution_Ramp ramps concurrent writers across a small set
// of fan-outs and reports the observed CAS retry distribution of the
// compare-and-swap loop of Store.putTx (tx_store.go: casMaxRetries attempts,
// waits below casBackoffBase << attempt). Each writer writes to its own
// stream (low contention on the parent-hash check, high contention on
// refs/heads/main) and to a shared "hot doc" (high contention on the
// parent-hash check). The casRetry hook, which putTx calls on every lost CAS
// attempt, feeds the counters; from those counts we derive per-write retry
// behaviour.
//
// What it asserts: a single writer never retries, and from 16 writers at
// least one retry happens (otherwise the test would no longer exercise the
// loop). The distribution itself is logged, not checked. And no
// acknowledged write is lost, whatever the contention: read afterwards
// through a runtime of its own, as another process reads the repository,
// every write PutTx returned without an error is a file of its stream, each
// stream holds its seed and its acknowledged writes and nothing else (a
// write that failed left nothing behind), the head of each stream is its
// last acknowledged write, and main gained exactly one commit per
// acknowledged write. Writers run as independent processes; skipped under
// -short.
func TestCASRetryDistribution_Ramp(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping CAS retry ramp under -short")
	}
	simulateIndependentProcesses(t, testRuntime)
	// 100 writes * 2 phases * 64 writers is too heavy for a -timeout 60s
	// run; we scale writes inversely with fan-out to keep the wall clock
	// bounded while still exercising the CAS retry loop at every level.
	cases := []struct {
		writers int
		writes  int
	}{
		{1, 100},
		{4, 50},
		{16, 25},
		{32, 15},
		{64, 10},
	}

	type result struct {
		writers         int
		ownTotalRetries int64
		ownHist         [casMaxRetries]int64
		hotTotalRetries int64
		hotHist         [casMaxRetries]int64
		ownWrites       int64
		hotWrites       int64
		ownErrors       int64
		hotErrors       int64
	}
	summaries := make([]result, 0, len(cases))

	for _, tc := range cases {
		writers := tc.writers
		writesPerWriter := tc.writes
		t.Run(fmt.Sprintf("writers=%d", writers), func(t *testing.T) {
			ctx := context.Background()
			repoDir := t.TempDir()
			// The ramp measures CAS retries, not durability: relaxed keeps
			// hundreds of contended writes from queueing on device flushes.
			store := testRuntime.NewStore(repoDir, StoreOptions{Durability: domain.DurabilityRelaxed})
			if err := store.Init(ctx); err != nil {
				t.Fatalf("Init returned error: %v", err)
			}

			// Seed the hot doc so all writers share a valid parent hash.
			hotStreamPath, hotParent, _ := writeTx(t, ctx, store, domain.Transaction{
				TxID:       "01HHOTBASE",
				Timestamp:  1,
				Collection: "hot",
				DocID:      "shared",
				Op:         domain.TxOpPut,
				Snapshot:   []byte(`{"v":0}`),
			})

			// Seed every writer's own doc serially so the concurrent
			// phase only races on patches, not on doc creation.
			ownStreams := make([]string, writers)
			ownParents := make([]string, writers)
			for i := 0; i < writers; i++ {
				sp, ph, _ := writeTx(t, ctx, store, domain.Transaction{
					TxID:       fmt.Sprintf("01HOWN%d-BASE", i),
					Timestamp:  int64(100 + i),
					Collection: "own",
					DocID:      fmt.Sprintf("w%d", i),
					Op:         domain.TxOpPut,
					Snapshot:   []byte(`{"v":0}`),
				})
				ownStreams[i] = sp
				ownParents[i] = ph
			}

			// Phase 1: own-doc writes. Each writer owns a unique stream,
			// so the parent-hash check always passes; any failure must
			// come from the CAS retry loop on refs/heads/main.
			ownCounter := &cascadeRetryCounter{}
			installRetryHook(t, ownCounter)
			// The repository as another process reads it: a runtime of its
			// own, whose one handle serves every check below (the writers'
			// runtime opens a handle per call here).
			reader := newTestRuntime(t)
			seeded := countMainCommits(t, reader, repoDir)
			// What each writer was told was written: the hashes of its
			// acknowledged writes, in order, each slice written by its
			// writer alone and read once the writers ended.
			ownAcked, hotAcked := make([][]string, writers), make([][]string, writers)

			var ownWrites, ownErrors atomic.Int64
			var wg sync.WaitGroup
			wg.Add(writers)
			for i := 0; i < writers; i++ {
				go func() {
					defer wg.Done()
					streamPath := ownStreams[i]
					currentParent := ownParents[i]
					for j := 0; j < writesPerWriter; j++ {
						tx := domain.Transaction{
							TxID:       fmt.Sprintf("01OWN%d-%d", i, j),
							Timestamp:  int64(1000 + i*writesPerWriter + j),
							Collection: "own",
							DocID:      fmt.Sprintf("w%d", i),
							Op:         domain.TxOpPatch,
							Patch:      []byte(`[{"op":"replace","path":"/v","value":1}]`),
							ParentHash: currentParent,
						}
						write, err := encodeTxWrite(streamPath, tx)
						if err != nil {
							t.Error(err)
							return
						}
						res, err := store.PutTx(ctx, write)
						if err != nil {
							// Under high CAS contention go-git may surface
							// "reference not found" / refs-changed errors
							// in addition to domain.ErrHeadChanged; the
							// telemetry hook has already counted the retry.
							ownErrors.Add(1)
							if h, lerr := store.LoadStreamHead(ctx, streamPath); lerr == nil && h != "" {
								currentParent = h
							}
							continue
						}
						ownWrites.Add(1)
						ownAcked[i] = append(ownAcked[i], res.TxHash)
						currentParent = res.TxHash
					}
				}()
			}
			testutil.WaitGroup(t, "the writers of their own documents", &wg)

			ownTotal := ownCounter.total()
			ownHist := ownCounter.snapshot()

			// Phase 2: hot-doc writes. All writers contend on the same
			// stream, so the parent-hash check rejects most attempts
			// before they reach the CAS retry loop.
			hotCounter := &cascadeRetryCounter{}
			installRetryHook(t, hotCounter)

			var hotWrites, hotErrors atomic.Int64
			currentHot := atomic.Value{}
			currentHot.Store(hotParent)

			wg = sync.WaitGroup{}
			wg.Add(writers)
			for i := 0; i < writers; i++ {
				go func() {
					defer wg.Done()
					for j := 0; j < writesPerWriter; j++ {
						parent, _ := currentHot.Load().(string)
						tx := domain.Transaction{
							TxID:       fmt.Sprintf("01HOT%d-%d", i, j),
							Timestamp:  int64(10_000 + i*writesPerWriter + j),
							Collection: "hot",
							DocID:      "shared",
							Op:         domain.TxOpPatch,
							Patch:      []byte(`[{"op":"replace","path":"/v","value":1}]`),
							ParentHash: parent,
						}
						write, err := encodeTxWrite(hotStreamPath, tx)
						if err != nil {
							t.Error(err)
							return
						}
						res, err := store.PutTx(ctx, write)
						if err != nil {
							hotErrors.Add(1)
							if h, lerr := store.LoadStreamHead(ctx, hotStreamPath); lerr == nil && h != "" {
								currentHot.Store(h)
							}
							continue
						}
						hotWrites.Add(1)
						hotAcked[i] = append(hotAcked[i], res.TxHash)
						currentHot.Store(res.TxHash)
					}
				}()
			}
			testutil.WaitGroup(t, "the writers of the hot document", &wg)

			hotTotal := hotCounter.total()
			hotHist := hotCounter.snapshot()

			r := result{
				writers:         writers,
				ownTotalRetries: ownTotal,
				ownHist:         ownHist,
				hotTotalRetries: hotTotal,
				hotHist:         hotHist,
				ownWrites:       ownWrites.Load(),
				hotWrites:       hotWrites.Load(),
				ownErrors:       ownErrors.Load(),
				hotErrors:       hotErrors.Load(),
			}
			summaries = append(summaries, r)

			t.Logf("writers=%d own: writes=%d errors=%d casRetries=%d hist=%v",
				writers, r.ownWrites, r.ownErrors, r.ownTotalRetries, r.ownHist)
			t.Logf("writers=%d hot: writes=%d errors=%d casRetries=%d hist=%v",
				writers, r.hotWrites, r.hotErrors, r.hotTotalRetries, r.hotHist)

			if writers == 1 {
				if ownTotal != 0 {
					t.Fatalf("single writer should never retry CAS on own doc, got %d", ownTotal)
				}
				if hotTotal != 0 {
					t.Fatalf("single writer should never retry CAS on hot doc, got %d", hotTotal)
				}
			}
			if writers >= 16 {
				// With 16+ concurrent writers we expect at least one
				// CAS retry across either path; otherwise the test
				// would be silently dead.
				if ownTotal == 0 && hotTotal == 0 {
					t.Fatalf("writers=%d: expected at least one CAS retry, observed none", writers)
				}
			}

			// No acknowledged write is lost, and no failed one was written.
			stored := reader.NewStore(repoDir, StoreOptions{})
			for i, acked := range ownAcked {
				rampStreamHolds(t, stored, ownStreams[i], ownParents[i], acked)
				last := append([]string{ownParents[i]}, acked...)[len(acked)]
				if head, err := stored.LoadStreamHead(ctx, ownStreams[i]); err != nil || head != last {
					t.Fatalf("head of %s = %q (%v), want its last acknowledged write %q", ownStreams[i], head, err, last)
				}
			}
			rampStreamHolds(t, stored, hotStreamPath, hotParent, slices.Concat(hotAcked...))
			if got, want := int64(countMainCommits(t, reader, repoDir)-seeded), r.ownWrites+r.hotWrites; got != want {
				t.Fatalf("main gained %d commits for %d acknowledged writes", got, want)
			}
		})
	}

	// Emit a final summary table so CI logs surface the ramp at a glance.
	t.Logf("CAS retry distribution summary (writers, ownRetries, hotRetries, ownHist[a0..a4], hotHist[a0..a4]):")
	for _, r := range summaries {
		t.Logf("  writers=%2d  ownRetries=%5d  hotRetries=%5d  ownHist=%v  hotHist=%v",
			r.writers, r.ownTotalRetries, r.hotTotalRetries, r.ownHist, r.hotHist)
	}
}

// BenchmarkCASContention is a companion benchmark that drives PutTx
// against a shared "hot" stream via b.RunParallel. It reports allocs
// and ns/op alongside the total CAS retries observed during the run.
//
// Writers run as independent processes. An op is one attempt: a write that
// loses on the document's head (domain.ErrHeadChanged) reloads the head and
// counts as an op too, so ns/op is per attempt, not per successful write.
// It is not in bench/gate.conf: its numbers serve investigations of
// contention, not the performance gate.
func BenchmarkCASContention(b *testing.B) {
	simulateIndependentProcesses(b, testRuntime)
	ctx := context.Background()
	repoDir := b.TempDir()
	store := NewStore(repoDir)
	if err := store.Init(ctx); err != nil {
		b.Fatalf("Init returned error: %v", err)
	}

	streamPath, parent, _ := writeTx(b, ctx, store, domain.Transaction{
		TxID:       "01BENCHBASE",
		Timestamp:  1,
		Collection: "bench",
		DocID:      "shared",
		Op:         domain.TxOpPut,
		Snapshot:   []byte(`{"v":0}`),
	})

	counter := &cascadeRetryCounter{}
	installRetryHook(b, counter)

	currentHead := atomic.Value{}
	currentHead.Store(parent)

	var writerSeq atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		id := writerSeq.Add(1)
		j := int64(0)
		for pb.Next() {
			j++
			h, _ := currentHead.Load().(string)
			tx := domain.Transaction{
				TxID:       fmt.Sprintf("01BENCH-%d-%d", id, j),
				Timestamp:  id*1_000_000 + j,
				Collection: "bench",
				DocID:      "shared",
				Op:         domain.TxOpPatch,
				Patch:      []byte(`[{"op":"replace","path":"/v","value":1}]`),
				ParentHash: h,
			}
			write, err := encodeTxWrite(streamPath, tx)
			if err != nil {
				b.Error(err)
				return
			}
			res, err := store.PutTx(ctx, write)
			if err != nil {
				if errors.Is(err, domain.ErrHeadChanged) {
					if newHead, lerr := store.LoadStreamHead(ctx, streamPath); lerr == nil {
						currentHead.Store(newHead)
					}
					continue
				}
				b.Errorf("PutTx: %v", err)
				return
			}
			currentHead.Store(res.TxHash)
		}
	})
	b.StopTimer()
	b.ReportMetric(float64(counter.total()), "cas_retries")
}

// rampStreamHolds fails the test unless the stream at streamPath holds
// exactly its seed and the acknowledged writes: every hash of acked is the
// content hash of one of its transaction files, and it has no file besides
// those and the seed. A missing hash is an acknowledged write that was lost;
// a file too many is a write that failed and was written all the same.
//
// Time: O(n·b) | Space: O(n·b), where n is the number of transactions of
// the stream and b their size: one full load, each file hashed once.
func rampStreamHolds(t *testing.T, store *Store, streamPath, seed string, acked []string) {
	t.Helper()
	blobs, err := store.LoadStreamTxs(context.Background(), streamPath)
	if err != nil {
		t.Fatalf("load %s: %v", streamPath, err)
	}
	stored := make(map[string]bool, len(blobs))
	for _, blob := range blobs {
		stored[hash.SHA256{}.SumHex(blob.Bytes)] = true
	}
	for _, want := range append([]string{seed}, acked...) {
		if !stored[want] {
			t.Fatalf("%s lost the acknowledged write %s (%d acknowledged, %d stored)", streamPath, want, len(acked), len(blobs)-1)
		}
	}
	if len(blobs) != len(acked)+1 {
		t.Fatalf("%s holds %d transactions for its seed and %d acknowledged writes: a write that failed was stored", streamPath, len(blobs), len(acked))
	}
}

// encodeTxWrite encodes tx as TxV3 and returns the chain.TxWrite that PutTx
// takes for it at streamPath, with its SHA-256 hash: no state entry, no
// expected head and no history mode (the store writes it in the append
// mode), which callers set when they need them. The write names no
// repository: the store that takes it is bound to one. It writes nothing.
//
// Errors: the encoder's, when tx does not encode.
// Concurrency: it touches no shared state and fails no test, so the
// goroutines a test starts build their writes with it (a goroutine that is
// not the test's may not call t.Fatalf) and report the error themselves.
//
// Time: O(x) | Space: O(x), where x is the size of the encoded transaction.
func encodeTxWrite(streamPath string, tx domain.Transaction) (chain.TxWrite, error) {
	txBytes, err := txv3.Encoder{}.Encode(tx)
	if err != nil {
		return chain.TxWrite{}, fmt.Errorf("encode %s: %w", tx.TxID, err)
	}
	return chain.TxWrite{StreamPath: streamPath, TxBytes: txBytes, TxHash: hash.SHA256{}.SumHex(txBytes), Tx: tx}, nil
}

// buildTxWrite is encodeTxWrite for the goroutine of a test: it fails the
// test with t.Fatalf when tx does not encode.
//
// Time: O(x) | Space: O(x), as encodeTxWrite.
func buildTxWrite(t testing.TB, streamPath string, tx domain.Transaction) chain.TxWrite {
	t.Helper()
	write, err := encodeTxWrite(streamPath, tx)
	if err != nil {
		t.Fatalf("Encode returned error: %v", err)
	}
	return write
}

// simulateIndependentProcesses disables the repository cache of rt so each
// goroutine behaves like a separate process with its own handle. Within a
// single process the cache serializes writers, so CAS retries only happen
// across processes.
//
// It sets the uncached hook for the rest of the test and restores the
// previous value at cleanup. Requires: no operation of rt runs while it
// changes the hook (a plain field): rt is the test's own, or the test does
// not call t.Parallel.
func simulateIndependentProcesses(tb testing.TB, rt *Runtime) {
	tb.Helper()
	previous := rt.hooks.uncached
	rt.hooks.uncached = true
	tb.Cleanup(func() { rt.hooks.uncached = previous })
}

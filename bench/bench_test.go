// Package bench holds LedgerDB's Go benchmarks for the SDK, the CLI and the
// resident `serve` mode.
//
// The SDK benchmarks drive pkg/ledgerdbsdk end to end against real
// repositories; cli_test.go runs the ledgerdb binary as separate processes,
// the way most clients call it; BenchmarkSnapshotCompaction runs the
// snapshot use case of the CLI directly, since the SDK has no snapshot
// call. Run them with:
//
//	go test -run '^$' -bench . ./bench/
//
// The performance gate (scripts/bench-gate.sh, configured by bench/gate.conf)
// runs these benchmarks on the base and on the head of every pull request and
// fails on significant slowdowns. A benchmark the gate compares must do the
// same work on both sides and in every round: build expensive fixtures once
// per process (sharedRepo) and pin the iteration count (-benchtime=Nx in
// gate.conf) wherever an operation gets more expensive as writes accumulate.
package bench

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	repoapp "github.com/osvaldoandrade/ledgerdb/internal/app/repo"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
	"github.com/osvaldoandrade/ledgerdb/pkg/ledgerdbsdk"
)

// benchCollection is the collection every benchmark writes and reads its
// documents in.
const benchCollection = "bench"

// fixtures holds the repositories that benchmarks share within one process.
// Go calls a benchmark function several times (b.N = 1, then larger counts),
// so a corpus seeded inside the function is rebuilt on every call: the old
// read benchmark wrote its 1,000 documents again on each of them.
//
// LEDGERDB_BENCH_FIXTURES names a directory that outlives the process, so
// repeated runs (the gate runs each benchmark once per round) seed the shared
// repositories once. A repository there is reused only after it was seeded
// completely, which its ".ready" marker records.
//
// Fields: dir is the fixture directory, made on first use; persistent says
// it is LEDGERDB_BENCH_FIXTURES's, which TestMain keeps; repos maps a
// "<layout>-<docs>" key to a seeded repository; bin is the ledgerdb binary
// cliBinary built.
// Concurrency: mu guards every field (sharedRepo, cliBinary and TestMain
// take it; fixturePathLocked and remember expect it held), so benchmarks
// that run at once seed each fixture once.
var fixtures struct {
	mu         sync.Mutex
	dir        string
	persistent bool
	repos      map[string]string
	bin        string
}

// TestMain runs the benchmarks, then removes the fixture directory unless it
// is the persistent one of LEDGERDB_BENCH_FIXTURES, which the next run
// reuses.
func TestMain(m *testing.M) {
	code := m.Run()
	fixtures.mu.Lock()
	if fixtures.dir != "" && !fixtures.persistent {
		_ = os.RemoveAll(fixtures.dir)
	}
	fixtures.mu.Unlock()
	os.Exit(code)
}

// fixturePathLocked returns name inside the fixture directory, which it
// makes on first use: LEDGERDB_BENCH_FIXTURES when set, else a new
// temporary directory. The caller holds fixtures.mu. It fails the benchmark
// with tb.Fatalf when the directory cannot be made.
//
// Time: O(1) | Space: O(1).
func fixturePathLocked(tb testing.TB, name string) string {
	tb.Helper()
	if fixtures.dir == "" {
		if dir := os.Getenv("LEDGERDB_BENCH_FIXTURES"); dir != "" {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				tb.Fatalf("fixture dir: %v", err)
			}
			fixtures.dir, fixtures.persistent = dir, true
		} else {
			dir, err := os.MkdirTemp("", "ledgerdb-bench-")
			if err != nil {
				tb.Fatalf("fixture dir: %v", err)
			}
			fixtures.dir = dir
		}
	}
	return filepath.Join(fixtures.dir, name)
}

// sharedRepo returns a repository holding docs documents, docKey(0) to
// docKey(docs-1) with samplePayload, in append history mode. It is written
// once per process and must only be read. It takes fixtures.mu for the
// whole call, and fails the benchmark with tb.Fatalf when seeding fails.
//
// Time: O(d·w) | Space: O(1) on the first call of the process for a layout
// and size whose fixture is not ready on disk, where d is docs and w the
// cost of one relaxed Put; O(1) otherwise.
func sharedRepo(tb testing.TB, layout ledgerdbsdk.StreamLayout, docs int) string {
	tb.Helper()
	fixtures.mu.Lock()
	defer fixtures.mu.Unlock()

	key := fmt.Sprintf("%s-%d", layout, docs)
	if repo, ok := fixtures.repos[key]; ok {
		return repo
	}
	repo := fixturePathLocked(tb, key)
	ready := repo + ".ready"
	if _, err := os.Stat(ready); err == nil {
		return remember(key, repo)
	}
	if err := os.RemoveAll(repo); err != nil { // a seed interrupted earlier
		tb.Fatalf("remove partial fixture: %v", err)
	}
	initRepo(tb, repo, layout, ledgerdbsdk.HistoryModeAppend)
	client := newClient(tb, repo, layout, ledgerdbsdk.HistoryModeAppend, ledgerdbsdk.DurabilityRelaxed)
	ctx := context.Background()
	for i := 0; i < docs; i++ {
		if _, err := client.Put(ctx, benchCollection, docKey(i), samplePayload(i)); err != nil {
			_ = client.Close()
			tb.Fatalf("seed put: %v", err)
		}
	}
	// Close waits for the background pack compaction of the SDK, so every
	// benchmark reads the same set of packs.
	if err := client.Close(); err != nil {
		tb.Fatalf("close seed client: %v", err)
	}
	if err := os.WriteFile(ready, nil, 0o644); err != nil {
		tb.Fatalf("mark fixture ready: %v", err)
	}
	return remember(key, repo)
}

// remember records a shared repository. The caller holds fixtures.mu.
func remember(key, repo string) string {
	if fixtures.repos == nil {
		fixtures.repos = make(map[string]string)
	}
	fixtures.repos[key] = repo
	return repo
}

// setupRepo initializes a fresh repository in b.TempDir() and returns an SDK
// client on it, closed when the benchmark ends. AutoSync is off: the
// benchmark repositories have no remote.
//
// Time: O(1) | Space: O(1): a fixed set of directories and files.
func setupRepo(b *testing.B, layout ledgerdbsdk.StreamLayout, history ledgerdbsdk.HistoryMode, durability ledgerdbsdk.Durability) (*ledgerdbsdk.Client, string) {
	b.Helper()
	repoPath := b.TempDir()
	initRepo(b, repoPath, layout, history)
	client := newClient(b, repoPath, layout, history, durability)
	b.Cleanup(func() { _ = client.Close() })
	return client, repoPath
}

// gitRuntime is the git runtime of the stores the benchmarks build
// themselves (repository creation, snapshot compaction). The SDK clients use
// the runtime of the SDK.
//
// Why package-level: one runtime per test binary, as a composition root
// makes one per process, so the stores of every benchmark share its handle
// cache as the stores of one process do. It is made at initialisation and
// never replaced, and a runtime may be used from any goroutine.
var gitRuntime = gitrepo.NewRuntime()

// initRepo creates a LedgerDB repository at repoPath with layout and history
// mode, as `ledgerdb init` does (repoapp.InitService), through a store of
// gitRuntime bound to it, which takes the path as it is. The history mode
// goes into the manifest only: a store has no history mode, every write
// carries its own, and init writes no transaction. It fails the benchmark
// with tb.Fatalf when init fails or the layout or mode is unknown.
//
// Time: O(1) | Space: O(1): a fixed set of directories and files.
func initRepo(tb testing.TB, repoPath string, layout ledgerdbsdk.StreamLayout, history ledgerdbsdk.HistoryMode) {
	tb.Helper()
	domainHistory := toDomainHistory(tb, history)
	store := gitRuntime.NewStore(repoPath, gitrepo.StoreOptions{})
	initSvc := repoapp.NewInitService(repoPath, repoapp.InitPorts{Store: store, Clock: platform.RealClock{}})
	if err := initSvc.Init(context.Background(), repoapp.InitOptions{
		Name:         "bench",
		StreamLayout: toDomainLayout(tb, layout),
		HistoryMode:  domainHistory,
	}); err != nil {
		tb.Fatalf("init repo: %v", err)
	}
}

// newClient opens an SDK client on repoPath without opening its sidecar
// index. The caller closes it. It fails the benchmark with tb.Fatalf when
// New fails.
//
// Time: O(1) | Space: O(1): New reads db.yaml.
func newClient(tb testing.TB, repoPath string, layout ledgerdbsdk.StreamLayout, history ledgerdbsdk.HistoryMode, durability ledgerdbsdk.Durability) *ledgerdbsdk.Client {
	tb.Helper()
	client, err := ledgerdbsdk.New(ledgerdbsdk.Config{
		RepoPath:     repoPath,
		AutoSync:     false,
		AutoWatch:    false,
		StreamLayout: layout,
		HistoryMode:  history,
		Durability:   durability,
	})
	if err != nil {
		tb.Fatalf("new client: %v", err)
	}
	return client
}

// docKey names the i-th document of a benchmark corpus: sharedRepo seeds
// docKey(0) to docKey(docs-1), and the read benchmarks draw their keys from
// that range.
func docKey(i int) string { return fmt.Sprintf("doc-%05d", i) }

// samplePayload returns a small, fixed-shape JSON document.
func samplePayload(i int) []byte {
	return []byte(fmt.Sprintf(`{"i":%d,"name":"bench","tags":["a","b"]}`, i))
}

// toDomainLayout returns the domain's value of an SDK stream layout, for the
// stores the benchmarks build without the SDK, and fails the benchmark with
// tb.Fatalf for a layout it does not know.
func toDomainLayout(tb testing.TB, layout ledgerdbsdk.StreamLayout) domain.StreamLayout {
	tb.Helper()
	switch layout {
	case ledgerdbsdk.StreamLayoutFlat:
		return domain.StreamLayoutFlat
	case ledgerdbsdk.StreamLayoutSharded:
		return domain.StreamLayoutSharded
	default:
		tb.Fatalf("unknown layout: %s", layout)
		return ""
	}
}

// toDomainHistory returns the domain's value of an SDK history mode, as
// toDomainLayout does for a layout, and fails the benchmark with tb.Fatalf
// for a mode it does not know.
func toDomainHistory(tb testing.TB, mode ledgerdbsdk.HistoryMode) domain.HistoryMode {
	tb.Helper()
	switch mode {
	case ledgerdbsdk.HistoryModeAppend:
		return domain.HistoryModeAppend
	case ledgerdbsdk.HistoryModeAmend:
		return domain.HistoryModeAmend
	default:
		tb.Fatalf("unknown history mode: %s", mode)
		return ""
	}
}

// latency records how long each timed operation takes, so a benchmark can
// report the median (p50-ms) next to the mean (sec/op). On shared CI disks a
// few writes stall for tens of milliseconds behind write-back: the stalls
// swing the mean of a write benchmark by ±50% from run to run but barely move
// its median, which is what the gate judges when a benchmark reports it.
//
// Concurrency: one benchmark goroutine; not safe for concurrent use.
type latency struct {
	samples []time.Duration
}

// newLatency allocates room for n samples up front, outside the timed loop.
//
// Time: O(n) | Space: O(n).
func newLatency(n int) *latency {
	return &latency{samples: make([]time.Duration, 0, n)}
}

// time runs op and records its duration. Within the room newLatency made,
// recording never grows the slice, so no copy lands inside the timed loop.
func (l *latency) time(op func()) {
	start := time.Now()
	op()
	l.samples = append(l.samples, time.Since(start))
}

// report adds the median of the recorded durations as p50-ms; it reports
// nothing when no sample was recorded. Call it after b.StopTimer: it sorts
// a copy of the samples.
//
// Time: O(n log n) | Space: O(n), where n is the number of samples.
func (l *latency) report(b *testing.B) {
	if len(l.samples) == 0 {
		return
	}
	sorted := slices.Clone(l.samples)
	slices.Sort(sorted)
	b.ReportMetric(float64(sorted[(len(sorted)-1)/2].Nanoseconds())/1e6, "p50-ms")
}

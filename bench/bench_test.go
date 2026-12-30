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
//
// A fixture must also be the same thing on both sides. The SDK merges the
// packs of its writes on a background goroutine, so the packs a seed leaves
// depend on how that goroutine raced it: two fixtures of the same documents
// once had 22 packs and 5, and every read searched four times as many pack
// indexes on one side. So a fixture is never read as its seed left it: git
// packs it into a set of packs that depends on its documents alone
// (packGeometric), a benchmark that builds its own repository writes it
// through the process of the package, whose merges run inside the write
// that triggers them (see process), and both check what they built
// (requirePacked, BenchmarkSnapshotCompaction) and fail instead of
// measuring something else.
//
// The fixtures need git on PATH; it runs without the user's and the
// system's configuration (git).
package bench

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	repoapp "github.com/osvaldoandrade/ledgerdb/internal/app/repo"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/wire/core"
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
// repositories once. A repository there is reused only after it was built
// completely, which its ".ready" marker records, and only while it still
// holds the packs it was built with (requirePacked).
//
// Fields: dir is the fixture directory, made on first use; persistent says
// it is LEDGERDB_BENCH_FIXTURES's, which TestMain keeps; repos maps the key
// of a fixture to its repository, built and checked; bin is the ledgerdb
// binary cliBinary built.
// Concurrency: mu guards every field (packedFixture, cliBinary and TestMain
// take it; fixturePathLocked and remember expect it held), so benchmarks
// that run at once build each fixture once.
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
// docKey(docs-1) with samplePayload, in append history mode, one commit per
// document, written by an SDK client with relaxed durability and packed as
// packedFixture packs every fixture. It must only be read.
//
// Why "-v2" in the key: a fixture directory that outlives the process may
// hold a repository of the same documents that an earlier version left as
// its seed left it; it has another name, so it is not taken for this one.
//
// Time: O(d·w + g) | Space: O(1) when it is built, where d is docs, w the
// cost of one relaxed Put and g the cost of packGeometric; see
// packedFixture otherwise.
func sharedRepo(tb testing.TB, layout ledgerdbsdk.StreamLayout, docs int) string {
	tb.Helper()
	return packedFixture(tb, fmt.Sprintf("%s-%d-v2", layout, docs), layout, docs, func(seed string) {
		client := newClient(tb, seed, layout, ledgerdbsdk.HistoryModeAppend, ledgerdbsdk.DurabilityRelaxed)
		ctx := context.Background()
		for i := 0; i < docs; i++ {
			if _, err := client.Put(ctx, benchCollection, docKey(i), samplePayload(i)); err != nil {
				_ = client.Close()
				tb.Fatalf("seed put: %v", err)
			}
		}
		// Close waits for the background pack compaction of the SDK, so git
		// reads packs that no merge is replacing.
		if err := client.Close(); err != nil {
			tb.Fatalf("close seed client: %v", err)
		}
	})
}

// packedFixture returns the repository of the fixture directory named key:
// a repository of layout, in append history mode, whose main is the line of
// commits commits that write wrote, packed by packGeometric. It is built
// once per process, or once per fixture directory when that one outlives
// the process. Benchmarks only read it, or work on a copy. It takes
// fixtures.mu for the whole call.
//
// The build: write fills a scratch repository beside the fixture (its path
// and ".seed"), which `ledgerdb init` made, with one commit per write;
// packGeometric packs that history into the fixture, another repository
// init made; the scratch one is removed.
//
// Requires: write leaves the scratch repository with exactly commits
// commits on main and nothing writing to it.
// Guarantees: the repository holds its objects in len(halves(commits))
// packs and no loose object, whoever built it and whenever: requirePacked
// checks it on the first use of every process, so the two sides of a
// comparison read the same number of packs of the same sizes, or the
// benchmark fails.
// Errors: tb.Fatalf when a step of the build fails or the check does.
// Why a scratch repository and not the packs replaced in place: the process
// that wrote them keeps the handle of the repository, and on Windows an
// open pack file cannot be deleted. Nothing opens the scratch one again;
// where it cannot be removed yet (Windows), it goes with the fixture
// directory.
//
// Time: O(W + g) | Space: O(1) on the first call of the process for a key
// whose fixture is not ready on disk, where W is the cost of write and g
// that of packGeometric; one listing of the object directories on the
// first call for one that is; O(1) after.
func packedFixture(tb testing.TB, key string, layout ledgerdbsdk.StreamLayout, commits int, write func(seed string)) string {
	tb.Helper()
	fixtures.mu.Lock()
	defer fixtures.mu.Unlock()
	if repo, ok := fixtures.repos[key]; ok {
		return repo
	}
	repo := fixturePathLocked(tb, key)
	ready, seed := repo+".ready", repo+".seed"
	if _, err := os.Stat(ready); err != nil {
		for _, dir := range []string{repo, seed} { // a build interrupted earlier
			if err := os.RemoveAll(dir); err != nil {
				tb.Fatalf("remove partial fixture: %v", err)
			}
			initRepo(tb, dir, layout, ledgerdbsdk.HistoryModeAppend)
		}
		write(seed)
		packGeometric(tb, seed, repo, commits)
		_ = os.RemoveAll(seed)
		if err := os.WriteFile(ready, nil, 0o644); err != nil {
			tb.Fatalf("mark fixture ready: %v", err)
		}
	}
	requirePacked(tb, repo, len(halves(commits)))
	return remember(key, repo)
}

// halves returns where the packs of a history of n commits end, as counts
// of commits from the oldest: each pack takes the older half, rounded up,
// of the commits the packs before it left, down to a pack of one commit.
// For 1,000 commits that is 500, 750, 875, 938, 969, 985, 993, 997, 999 and
// 1,000: ten packs.
//
// Why halves: it is the shape LedgerDB's own compaction converges to, a
// geometric progression of factor 2 with the newest writes in the smallest
// packs (objstore.MergeDuePacks), so a read still searches several pack
// indexes of very different sizes, as it does in a repository in use; one
// pack would hide what a lookup costs per pack.
//
// Time: O(log n) | Space: O(log n).
func halves(n int) []int {
	var ends []int
	for done := 0; done < n; {
		done += (n - done + 1) / 2
		ends = append(ends, done)
	}
	return ends
}

// packGeometric copies the history of main of the repository at seed into
// the repository at repo, which has no object yet, as one pack per range of
// halves(commits): `git pack-objects --revs` writes each range of commits,
// with the trees and blobs they add, straight into objects/pack of repo,
// and main of repo is then set to the tip.
//
// Requires: main of seed is a line of exactly commits commits (the append
// mode makes one per write), and nothing writes seed meanwhile.
// Guarantees: repo holds every object main reaches, whole (--window=0: no
// delta, as in the packs LedgerDB writes, whose compressed objects git
// copies as they are), in len(halves(commits)) packs of a .pack and an .idx
// each, and git's connectivity check passes. The packs depend on the
// history alone: not on how the seed's own packs were merged, and not on
// the code of the side that wrote them.
// Errors: tb.Fatalf when the history has another length or git fails.
//
// Time: O(o + c) | Space: O(1) here, where o is the number of objects and c
// the number of commits git walks; one git process per pack and four more.
func packGeometric(tb testing.TB, seed, repo string, commits int) {
	tb.Helper()
	tip := git(tb, seed, "", "rev-parse", "--verify", "refs/heads/main")
	if n := git(tb, seed, "", "rev-list", "--count", tip); n != strconv.Itoa(commits) {
		tb.Fatalf("the seed has %s commits, want %d: one per write", n, commits)
	}
	packs := filepath.Join(repo, "objects", "pack")
	if err := os.MkdirAll(packs, 0o755); err != nil {
		tb.Fatalf("pack directory: %v", err)
	}
	from := 0
	for _, to := range halves(commits) {
		revs := fmt.Sprintf("%s~%d\n", tip, commits-to)
		if from > 0 {
			revs += fmt.Sprintf("^%s~%d\n", tip, commits-from)
		}
		git(tb, seed, revs, "-c", "pack.writeReverseIndex=false", "pack-objects", "--revs", "--window=0", "--depth=0", "-q",
			filepath.Join(packs, "pack"))
		from = to
	}
	git(tb, repo, "", "update-ref", "refs/heads/main", tip)
	git(tb, repo, "", "fsck", "--connectivity-only")
}

// requirePacked fails the benchmark unless the repository at repo holds
// exactly packs packs, each with its index, and no loose object: the state
// packGeometric leaves. It is what makes a fixture that differs fail
// loudly: a repository with other packs would be read at another cost, and
// the comparison would measure the fixtures.
//
// Errors: tb.Fatalf, naming what it found and how to rebuild the fixture.
//
// Time: O(e) | Space: O(e), where e is the number of entries of objects/
// and of its subdirectories.
func requirePacked(tb testing.TB, repo string, packs int) {
	tb.Helper()
	objects := filepath.Join(repo, "objects")
	count := func(pattern string) int {
		matches, err := filepath.Glob(filepath.Join(objects, pattern))
		if err != nil {
			tb.Fatalf("list %s: %v", pattern, err)
		}
		return len(matches)
	}
	gotPacks, gotIdx, loose := count("pack/pack-*.pack"), count("pack/pack-*.idx"), count("[0-9a-f][0-9a-f]/*")
	if gotPacks != packs || gotIdx != packs || loose != 0 {
		tb.Fatalf("fixture %s holds %d packs, %d pack indexes and %d loose objects, want %d, %d and 0: "+
			"something wrote to it; remove it and its .ready file, and run again", repo, gotPacks, gotIdx, loose, packs, packs)
	}
}

// git runs git with args in the repository at dir, feeding it stdin, and
// returns its standard output without the surrounding space. git reads
// neither the user's nor the system's configuration (GIT_CONFIG_GLOBAL is
// the null device, GIT_CONFIG_NOSYSTEM is set), so a setting of the machine
// (a pack window, a compression level) cannot change a fixture.
//
// Errors: tb.Fatalf, quoting git's standard error, when git is not on PATH
// or exits with an error.
//
// Time: O(1) | Space: O(o + e) here, besides the process, where o and e are
// the sizes of its two outputs.
func git(tb testing.TB, dir, stdin string, args ...string) string {
	tb.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_CONFIG_NOSYSTEM=1")
	cmd.Stdin = strings.NewReader(stdin)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		tb.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, stderr.String())
	}
	return strings.TrimSpace(string(out))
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

// process is the process of the benchmarks that build what the SDK has no
// call for: the creation of a repository, snapshot compaction, a revert on
// a stream they wrote themselves. It is the shared composition root
// (internal/wire/core), so its stores and use cases are wired as the CLI's
// and the SDK's are, by the same constructors. The SDK clients use the
// process of the SDK.
//
// Its git runtime is as core.NewProcess made it: a write merges the packs
// that are due before it returns, so a repository written through it holds
// the same packs every time, where the SDK's background merges would leave
// what their race with the writes gave.
//
// Why package-level: one process per test binary, as a composition root
// makes one per process, so the stores of every benchmark share its handle
// cache and its id generator as the stores of one process do. It is made at
// initialisation and never replaced, and a process may be used from any
// goroutine.
var process = core.NewProcess()

// initRepo creates a LedgerDB repository at repoPath with layout and history
// mode, as `ledgerdb init` does (repoapp.InitService), through a store of
// process bound to it, which takes the path as it is, and with the clock of
// process. The store has relaxed durability: no benchmark times this init
// (BenchmarkCLIInit runs the command), so its db.yaml is not flushed to the
// device, which every repository a benchmark makes would otherwise pay
// for. The history mode goes into the manifest only: a store has no
// history mode, every write carries its own, and init writes no
// transaction. It fails the benchmark with tb.Fatalf when init fails or the
// layout or mode is unknown.
//
// Time: O(1) | Space: O(1): a fixed set of directories and files.
func initRepo(tb testing.TB, repoPath string, layout ledgerdbsdk.StreamLayout, history ledgerdbsdk.HistoryMode) {
	tb.Helper()
	domainHistory := toDomainHistory(tb, history)
	store := process.Repo(repoPath, gitrepo.StoreOptions{Durability: domain.DurabilityRelaxed}).Store
	initSvc := repoapp.NewInitService(repoPath, repoapp.InitPorts{Store: store, Clock: process.Codecs.Clock})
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

// report adds the median of the recorded durations as p50-ms, the unit the
// gate judges a write benchmark by; it reports nothing when no sample was
// recorded. Call it after b.StopTimer: it sorts a copy of the samples.
//
// Time: O(n log n) | Space: O(n), where n is the number of samples.
func (l *latency) report(b *testing.B) { l.reportAs(b, "p50-ms") }

// reportAs adds the median of the recorded durations, in milliseconds, as
// unit, which ends in "-ms" for the gate to judge it as a time; it reports
// nothing when no sample was recorded. Call it after b.StopTimer.
//
// Time: O(n log n) | Space: O(n), where n is the number of samples.
func (l *latency) reportAs(b *testing.B, unit string) {
	if len(l.samples) == 0 {
		return
	}
	sorted := slices.Clone(l.samples)
	slices.Sort(sorted)
	b.ReportMetric(float64(sorted[(len(sorted)-1)/2].Nanoseconds())/1e6, unit)
}

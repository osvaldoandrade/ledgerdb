package bench

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/pkg/ledgerdbsdk"
)

// The cold-command benchmarks run the commands a client runs once for a
// repository, or once in a while: init, collection apply, clone, migrate
// apply, and the two reports that read every document, integrity verify and
// stats. Like BenchmarkCLIDocGet they run the ledgerdb binary, one process
// per operation, so they time what the caller waits for: the start of the
// process, the work, and the flushes.
//
// The four that write run at two durabilities, as sub-benchmarks: full, the
// default of the CLI, where the command flushes what it wrote to the device,
// and relaxed, where it does not. A device flush takes as long as the rest
// of such a command, and its latency moves by tens of percent from one
// minute to the next on the same disk (5 to 9 ms on the laptop this was
// written on), so the performance gate compares the relaxed halves only
// (bench/gate.conf): the same code, without the part no 10% limit can hold.
// The full halves are for local comparisons, where a flush that was added
// or dropped shows as a whole step of the median.

// coldCorpusSize is the number of documents of the repository that
// BenchmarkCLIClone clones: 100 documents make a clone of about 1,700
// objects, enough for the transfer to count beside the start of the
// processes, and a tenth of the time a clone of the read corpus takes.
const coldCorpusSize = 100

// benchCold runs one ledgerdb command per iteration at each durability, as
// the sub-benchmarks durability=full and durability=relaxed, and reports
// the median latency of the commands (p50-ms) and their peak resident
// memory (peak-rss-B/op). prepare is called before each command with the
// timer stopped: it makes what iteration i needs under dir, the directory
// of the sub-benchmark, and returns the arguments of the command, which run
// after the global flags --durability, --sync=false and --json.
//
// Time: O(N·(p + c)) | Space: O(N), where N is b.N, p the cost of prepare
// and c that of one command.
func benchCold(b *testing.B, prepare func(b *testing.B, dir string, i int) []string) {
	bin := cliBinary(b)
	for _, durability := range []string{"full", "relaxed"} {
		b.Run("durability="+durability, func(b *testing.B) {
			dir := b.TempDir()
			var peak float64
			lat := newLatency(b.N)
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				args := append([]string{"--durability", durability, "--sync=false", "--json"}, prepare(b, dir, i)...)
				b.StartTimer()
				lat.time(func() { peak = max(peak, runCLI(b, bin, args...)) })
			}
			b.StopTimer()
			b.ReportMetric(peak, "peak-rss-B/op")
			lat.report(b)
		})
	}
}

// writeFile writes data to the file at path, making its directory, and
// fails the benchmark with b.Fatalf when it cannot.
//
// Time: O(n) | Space: O(1), where n is len(data).
func writeFile(b *testing.B, path, data string) {
	b.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		b.Fatalf("make %s: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte(data), 0o644); err != nil {
		b.Fatalf("write %s: %v", path, err)
	}
}

// coldSchema is the JSON Schema the collection and migration benchmarks
// apply: one typed field, as a first schema has.
const coldSchema = `{"type":"object","properties":{"name":{"type":"string"}}}`

// BenchmarkCLIInit runs `ledgerdb init`, each time for a repository that
// does not exist yet: a bare git repository, its configuration and db.yaml.
// The performance gate compares durability=relaxed (bench/gate.conf).
func BenchmarkCLIInit(b *testing.B) {
	benchCold(b, func(_ *testing.B, dir string, i int) []string {
		return []string{"--repo", filepath.Join(dir, fmt.Sprintf("repo-%d", i)), "init", "--name", "bench"}
	})
}

// BenchmarkCLICollectionApply runs `ledgerdb collection apply` with a
// schema and one index, each time for a collection the repository does not
// have yet: the command checks the schema and writes the two files of the
// collection. The repository is made before the first command, with its
// collections directory, so every timed command makes one directory and two
// files. The performance gate compares durability=relaxed
// (bench/gate.conf).
func BenchmarkCLICollectionApply(b *testing.B) {
	benchCold(b, func(b *testing.B, dir string, i int) []string {
		repo, schema := filepath.Join(dir, "repo"), filepath.Join(dir, "schema.json")
		if i == 0 {
			initRepo(b, repo, ledgerdbsdk.StreamLayoutSharded, ledgerdbsdk.HistoryModeAppend)
			writeFile(b, schema, coldSchema)
			if err := os.Mkdir(filepath.Join(repo, "collections"), 0o755); err != nil {
				b.Fatalf("make collections: %v", err)
			}
		}
		return []string{"--repo", repo, "collection", "apply", fmt.Sprintf("users%d", i), "--schema", schema, "--indexes", "name"}
	})
}

// BenchmarkCLIClone runs `ledgerdb clone` of a file:// URL, each time into
// a directory that does not exist yet: the shared repository of
// coldCorpusSize documents, whose packs are the same on both sides of a
// comparison (sharedRepo). A clone flushes nothing of the copy and flushes
// the db.yaml it writes at any durability, so its two halves do the same
// work today; the performance gate compares durability=relaxed
// (bench/gate.conf).
func BenchmarkCLIClone(b *testing.B) {
	origin := "file://" + filepath.ToSlash(sharedRepo(b, ledgerdbsdk.StreamLayoutSharded, coldCorpusSize))
	benchCold(b, func(_ *testing.B, dir string, i int) []string {
		return []string{"clone", origin, filepath.Join(dir, fmt.Sprintf("clone-%d", i))}
	})
}

// BenchmarkCLIMigrateApply runs `ledgerdb migrate apply` in a repository
// with two pending migrations, made anew before each command: each
// migration is a collection apply, and the command records both in
// db.yaml. The performance gate compares durability=relaxed
// (bench/gate.conf).
func BenchmarkCLIMigrateApply(b *testing.B) {
	benchCold(b, func(b *testing.B, dir string, i int) []string {
		repo := filepath.Join(dir, fmt.Sprintf("repo-%d", i))
		initRepo(b, repo, ledgerdbsdk.StreamLayoutSharded, ledgerdbsdk.HistoryModeAppend)
		for n, collection := range []string{"users", "orders"} {
			writeFile(b, filepath.Join(repo, "migrations", fmt.Sprintf("%04d_%s.json", n+1, collection)),
				fmt.Sprintf(`{"collection":%q,"schema":%s,"indexes":["name"]}`, collection, coldSchema))
		}
		return []string{"--repo", repo, "migrate", "apply"}
	})
}

// benchReport runs one ledgerdb command that reads the whole shared
// read corpus per iteration, and reports the peak resident memory of those
// processes (peak-rss-B/op) beside the time. The corpus is the packed
// fixture of sharedRepo, so both sides of a comparison read the same packs.
//
// Time: O(N·c) | Space: O(1), where N is b.N and c the cost of the command
// on readCorpusSize documents, besides building the corpus on the first
// call of the process.
func benchReport(b *testing.B, command ...string) {
	bin := cliBinary(b)
	args := append([]string{"--repo", sharedRepo(b, ledgerdbsdk.StreamLayoutSharded, readCorpusSize), "--sync=false", "--json"}, command...)
	var peak float64
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		peak = max(peak, runCLI(b, bin, args...))
	}
	b.StopTimer()
	b.ReportMetric(peak, "peak-rss-B/op")
}

// BenchmarkCLIIntegrityVerify runs `ledgerdb integrity verify` on the
// shared 1,000-document repository: it reads and checks the chain of every
// document, so a read that became linear in something it should not shows
// here as time, and a scan that keeps what it read as memory. The
// performance gate compares both (bench/gate.conf).
func BenchmarkCLIIntegrityVerify(b *testing.B) { benchReport(b, "integrity", "verify") }

// BenchmarkCLIStats runs `ledgerdb stats` on the shared 1,000-document
// repository: it counts the documents of every collection and the depth of
// their chains, and measures the object store. The performance gate
// compares its time and its memory (bench/gate.conf).
func BenchmarkCLIStats(b *testing.B) { benchReport(b, "stats") }

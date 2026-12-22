package bench

import (
	"bufio"
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/pkg/ledgerdbsdk"
)

// The CLI benchmarks run the ledgerdb binary as one process per operation,
// the way most clients call LedgerDB. They include process start, opening the
// repository and its pack indexes, and printing JSON. Each also reports the
// peak resident memory of those processes: a one-shot process must not pay
// for the size of the repository.
//
// LEDGERDB_BENCH_BIN selects the binary (the performance gate builds one per
// side of the comparison). Without it the benchmarks build ./cmd/ledgerdb once
// per test process.

// cliBinary returns the ledgerdb binary the CLI benchmarks run.
func cliBinary(b *testing.B) string {
	b.Helper()
	if bin := os.Getenv("LEDGERDB_BENCH_BIN"); bin != "" {
		return bin
	}
	fixtures.mu.Lock()
	defer fixtures.mu.Unlock()
	if fixtures.bin != "" {
		return fixtures.bin
	}
	root, err := exec.Command("go", "list", "-m", "-f", "{{.Dir}}").Output()
	if err != nil {
		b.Fatalf("locate module: %v", err)
	}
	bin := fixturePathLocked(b, "ledgerdb")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	cmd := exec.Command("go", "build", "-o", bin, "./cmd/ledgerdb")
	cmd.Dir = strings.TrimSpace(string(root))
	if out, err := cmd.CombinedOutput(); err != nil {
		b.Fatalf("build ledgerdb: %v\n%s", err, out)
	}
	fixtures.bin = bin
	return bin
}

// runCLI runs one ledgerdb command to completion and returns the peak
// resident memory of the process in bytes (0 where the platform does not
// report it).
func runCLI(b *testing.B, bin string, args ...string) float64 {
	cmd := exec.Command(bin, args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		b.Fatalf("ledgerdb %s: %v\n%s", strings.Join(args, " "), err, stderr.String())
	}
	return peakRSS(cmd.ProcessState)
}

// BenchmarkCLIDocGet runs `ledgerdb doc get` once per read on the shared
// 1,000-document repository.
func BenchmarkCLIDocGet(b *testing.B) {
	bin := cliBinary(b)
	repo := sharedRepo(b, ledgerdbsdk.StreamLayoutSharded, readCorpusSize)
	keys := randomKeys(b.N)

	var peak float64
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		peak = max(peak, runCLI(b, bin, "--repo", repo, "--sync=false", "--json", "doc", "get", benchCollection, keys[i]))
	}
	b.StopTimer()
	b.ReportMetric(peak, "peak-rss-B/op")
}

// BenchmarkCLIDocPut runs `ledgerdb doc put` once per write into a fresh
// repository, with relaxed durability: BenchmarkPutDurable covers flushes.
func BenchmarkCLIDocPut(b *testing.B) {
	bin := cliBinary(b)
	repo := b.TempDir()
	initRepo(b, repo, ledgerdbsdk.StreamLayoutSharded, ledgerdbsdk.HistoryModeAppend)
	payloads := make([]string, b.N)
	for i := range payloads {
		payloads[i] = string(samplePayload(i))
	}

	var peak float64
	lat := newLatency(b.N)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		lat.time(func() {
			peak = max(peak, runCLI(b, bin, "--repo", repo, "--sync=false", "--durability", "relaxed", "--json",
				"doc", "put", benchCollection, docKey(i), "--payload", payloads[i]))
		})
	}
	b.StopTimer()
	b.ReportMetric(peak, "peak-rss-B/op")
	lat.report(b)
}

// BenchmarkServeDocGet sends `doc get` requests to one resident
// `ledgerdb serve --stdio` process on the shared 1,000-document repository.
func BenchmarkServeDocGet(b *testing.B) {
	bin := cliBinary(b)
	if err := exec.Command(bin, "serve", "--help").Run(); err != nil {
		b.Skip("this ledgerdb build has no serve mode")
	}
	repo := sharedRepo(b, ledgerdbsdk.StreamLayoutSharded, readCorpusSize)

	cmd := exec.Command(bin, "serve", "--stdio", "--repo", repo, "--auto-maintenance=false")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		b.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		b.Fatal(err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		b.Fatalf("start serve: %v", err)
	}
	defer func() {
		_ = stdin.Close()
		_ = cmd.Wait()
	}()
	responses := bufio.NewReaderSize(stdout, 1<<20)

	request := func(id int, key string) []byte {
		line, err := json.Marshal(map[string]any{
			"id":   id,
			"args": []string{"--json", "--sync=false", "doc", "get", benchCollection, key},
		})
		if err != nil {
			b.Fatal(err)
		}
		return append(line, '\n')
	}
	roundTrip := func(req []byte) {
		if _, err := stdin.Write(req); err != nil {
			b.Fatalf("serve write: %v\n%s", err, stderr.String())
		}
		line, err := responses.ReadBytes('\n')
		if err != nil {
			b.Fatalf("serve read: %v\n%s", err, stderr.String())
		}
		var resp struct {
			ExitCode int    `json:"exit_code"`
			Stderr   string `json:"stderr"`
		}
		if err := json.Unmarshal(line, &resp); err != nil || resp.ExitCode != 0 {
			b.Fatalf("serve response %q: %v", line, err)
		}
	}

	roundTrip(request(-1, docKey(0))) // opens the repository handle
	keys := randomKeys(b.N)
	reqs := make([][]byte, b.N)
	for i := range reqs {
		reqs[i] = request(i, keys[i])
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		roundTrip(reqs[i])
	}
}

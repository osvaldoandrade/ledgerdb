package bench

import (
	"context"
	"math/rand"
	"os"
	"strconv"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/pkg/ledgerdbsdk"
)

// readCorpusSize is the number of documents in the corpus that the read
// benchmarks sample. BENCH_READ_CORPUS overrides it (for example 10000 or
// 100000) to look at larger tiers locally; the gate uses the default.
//
// Why package-level: every read benchmark, and randomKeys, must agree on
// the corpus that sharedRepo seeds once per process. It is read from the
// environment at initialisation and nothing writes it afterwards.
var readCorpusSize = readEnvInt("BENCH_READ_CORPUS", 1_000)

// readEnvInt returns the positive integer the environment variable key
// holds, or fallback when it is unset, empty, not a number or not positive.
//
// Time: O(n) | Space: O(1), where n is the length of the value.
func readEnvInt(key string, fallback int) int {
	if raw := os.Getenv(key); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			return n
		}
	}
	return fallback
}

// randomKeys returns n document keys of the read corpus in a fixed
// pseudo-random order, so both sides of a comparison read the same documents.
//
// Time: O(n) | Space: O(n).
func randomKeys(n int) []string {
	rng := rand.New(rand.NewSource(1))
	keys := make([]string, n)
	for i := range keys {
		keys[i] = docKey(rng.Intn(readCorpusSize))
	}
	return keys
}

// benchGet times warm SDK reads: one long-lived client whose repository
// handle and pack indexes are already open, reading the shared corpus of
// layout in the order of randomKeys. One read outside the timed loop warms
// the handle.
//
// Time: O(N·g) | Space: O(N), where N is b.N and g the cost of one Get,
// besides seeding the corpus on the first call of the process.
func benchGet(b *testing.B, layout ledgerdbsdk.StreamLayout) {
	repo := sharedRepo(b, layout, readCorpusSize)
	client := newClient(b, repo, layout, ledgerdbsdk.HistoryModeAppend, ledgerdbsdk.DurabilityRelaxed)
	defer func() { _ = client.Close() }()
	ctx := context.Background()
	if _, err := client.Get(ctx, benchCollection, docKey(0)); err != nil {
		b.Fatalf("warm get: %v", err)
	}
	keys := randomKeys(b.N)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := client.Get(ctx, benchCollection, keys[i]); err != nil {
			b.Fatalf("get %s: %v", keys[i], err)
		}
	}
}

// BenchmarkGetFlat times warm SDK reads (benchGet) of the shared corpus in
// the flat layout. The performance gate compares it (bench/gate.conf): it
// is the hot path of reading a document.
func BenchmarkGetFlat(b *testing.B) { benchGet(b, ledgerdbsdk.StreamLayoutFlat) }

// BenchmarkGetSharded times warm SDK reads (benchGet) of the shared corpus
// in the sharded layout, the default of a new repository; the performance
// gate compares it (bench/gate.conf).
func BenchmarkGetSharded(b *testing.B) { benchGet(b, ledgerdbsdk.StreamLayoutSharded) }

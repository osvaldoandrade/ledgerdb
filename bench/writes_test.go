package bench

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/pkg/ledgerdbsdk"
)

// The put and patch benchmarks write with DurabilityRelaxed. They time the
// CPU work of a write (canonical JSON, encoding, hashing, tree edits, the
// pack) without device flushes, whose latency on shared CI disks would hide
// small regressions. BenchmarkPutDurable keeps the SDK default durability,
// so an extra flush per write still shows. Every write benchmark reports the
// median latency of its writes (p50-ms), which the gate judges instead of the
// mean: write-back stalls on CI runners swing the mean, not the median. A
// write gets slower as the repository grows, so the gate runs every write
// benchmark with a fixed iteration count.

// patchOps returns a JSON Patch (RFC 6902) replacing the "i" field.
func patchOps(i int) []byte {
	return []byte(fmt.Sprintf(`[{"op":"replace","path":"/i","value":%d}]`, i))
}

// largePayload returns a JSON document of about size bytes, like the run
// records of 140 to 260 KB that desktop workloads rewrite in full. Its
// hex digests keep it from compressing much better than real data.
//
// Time: O(size) | Space: O(size).
func largePayload(size int) []byte {
	var sb strings.Builder
	sb.WriteString(`{"steps":[`)
	for i := 0; sb.Len() < size-64; i++ {
		if i > 0 {
			sb.WriteByte(',')
		}
		sum := sha256.Sum256([]byte(fmt.Sprintf("step-%d", i)))
		fmt.Fprintf(&sb, `{"n":%d,"status":"done","label":"step %d of the run","digest":"%s"}`, i, i, hex.EncodeToString(sum[:]))
	}
	sb.WriteString(`],"status":"running"}`)
	return []byte(sb.String())
}

// benchPuts writes b.N new documents with payload(i) through one client of
// a fresh repository (setupRepo), and reports the median latency of the
// writes (p50-ms). Keys and payloads are made before the timer starts.
//
// Time: O(N·w) | Space: O(N·p), where N is b.N, w the cost of one Put and p
// the size of a payload.
func benchPuts(b *testing.B, layout ledgerdbsdk.StreamLayout, history ledgerdbsdk.HistoryMode, durability ledgerdbsdk.Durability, payload func(int) []byte) {
	client, _ := setupRepo(b, layout, history, durability)
	ctx := context.Background()
	keys := make([]string, b.N)
	payloads := make([][]byte, b.N)
	for i := range keys {
		keys[i], payloads[i] = docKey(i), payload(i)
	}

	lat := newLatency(b.N)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		lat.time(func() {
			if _, err := client.Put(ctx, benchCollection, keys[i], payloads[i]); err != nil {
				b.Fatalf("put: %v", err)
			}
		})
	}
	b.StopTimer()
	lat.report(b)
}

// benchPut runs benchPuts with small documents and relaxed durability in
// layout, as one sub-benchmark per history mode (append, amend).
//
// Time: O(N·w) | Space: O(N), as benchPuts, per history mode.
func benchPut(b *testing.B, layout ledgerdbsdk.StreamLayout) {
	for _, mode := range []ledgerdbsdk.HistoryMode{ledgerdbsdk.HistoryModeAppend, ledgerdbsdk.HistoryModeAmend} {
		b.Run(string(mode), func(b *testing.B) {
			benchPuts(b, layout, mode, ledgerdbsdk.DurabilityRelaxed, samplePayload)
		})
	}
}

// benchPatch times b.N patches of one document, seeded with one put, in a
// fresh repository of layout with relaxed durability, as one sub-benchmark
// per history mode (append, amend), and reports the median latency of the
// patches (p50-ms). The patches are made before the timer starts.
//
// Time: O(N·w) | Space: O(N), per history mode, where N is b.N and w the
// cost of one Patch.
func benchPatch(b *testing.B, layout ledgerdbsdk.StreamLayout) {
	for _, mode := range []ledgerdbsdk.HistoryMode{ledgerdbsdk.HistoryModeAppend, ledgerdbsdk.HistoryModeAmend} {
		b.Run(string(mode), func(b *testing.B) {
			client, _ := setupRepo(b, layout, mode, ledgerdbsdk.DurabilityRelaxed)
			ctx := context.Background()

			// Seed one document; the loop patches it again and again.
			const docID = "patch-target"
			if _, err := client.Put(ctx, benchCollection, docID, samplePayload(0)); err != nil {
				b.Fatalf("seed put: %v", err)
			}
			ops := make([][]byte, b.N)
			for i := range ops {
				ops[i] = patchOps(i + 1)
			}

			lat := newLatency(b.N)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				lat.time(func() {
					if _, err := client.Patch(ctx, benchCollection, docID, ops[i]); err != nil {
						b.Fatalf("patch: %v", err)
					}
				})
			}
			b.StopTimer()
			lat.report(b)
		})
	}
}

// BenchmarkPutFlat times new-document writes in the flat layout (benchPut),
// the CPU work of the write path; the performance gate compares it
// (bench/gate.conf, 200 iterations).
func BenchmarkPutFlat(b *testing.B) { benchPut(b, ledgerdbsdk.StreamLayoutFlat) }

// BenchmarkPutSharded times new-document writes in the sharded layout
// (benchPut); the performance gate compares it (bench/gate.conf, 200
// iterations).
func BenchmarkPutSharded(b *testing.B) { benchPut(b, ledgerdbsdk.StreamLayoutSharded) }

// BenchmarkPatchFlat times patches of one document in the flat layout
// (benchPatch), which read the document before they write; the performance
// gate compares it (bench/gate.conf, 200 iterations).
func BenchmarkPatchFlat(b *testing.B) { benchPatch(b, ledgerdbsdk.StreamLayoutFlat) }

// BenchmarkPatchSharded times patches of one document in the sharded layout
// (benchPatch); the performance gate compares it (bench/gate.conf, 200
// iterations).
func BenchmarkPatchSharded(b *testing.B) { benchPatch(b, ledgerdbsdk.StreamLayoutSharded) }

// BenchmarkPutLarge writes 256 KiB documents, the size of the hot documents
// that dominate the weight of real repositories, and reports the bytes
// written per second besides the median latency; the performance gate
// compares it (bench/gate.conf, 50 iterations).
func BenchmarkPutLarge(b *testing.B) {
	payload := largePayload(256 << 10)
	b.SetBytes(int64(len(payload)))
	benchPuts(b, ledgerdbsdk.StreamLayoutSharded, ledgerdbsdk.HistoryModeAppend, ledgerdbsdk.DurabilityRelaxed,
		func(int) []byte { return payload })
}

// BenchmarkPutDurable writes with the SDK default durability (ordered): each
// write is synced to disk, in order, before it is acknowledged (without the
// full device flush of DurabilityFull). The performance gate compares it
// (bench/gate.conf, 50 iterations), so an extra flush per write shows.
func BenchmarkPutDurable(b *testing.B) {
	benchPuts(b, ledgerdbsdk.StreamLayoutSharded, ledgerdbsdk.HistoryModeAppend, ledgerdbsdk.DefaultDurability, samplePayload)
}

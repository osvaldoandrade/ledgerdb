package objstore

import (
	"context"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/packread"
)

// The fixture of BenchmarkMergePacks: mergeBenchPacks packs, the number a
// compaction starts at, of mergeBenchObjects objects each, about what one
// write of a small document stores in the sharded layout (a commit, the
// trees on two paths and four blobs).
const (
	mergeBenchPacks   = CompactTriggerPacks
	mergeBenchObjects = 17
)

// writeMergeBenchPacks stores the fixture of BenchmarkMergePacks under
// gitDir, with relaxed durability, and returns its packs as ListPacks lists
// them: pack p holds mergeBenchObjects blobs of 64 bytes to 8 KiB (object j
// has 64<<(j%8) bytes), filled from a generator seeded with p.
//
// Guarantees: the same packs, byte for byte, on every call and on every
// side of a comparison: sizes and contents depend on nothing but p and j,
// and every object has the id git gives its content. The contents do not
// compress, so a merge copies as many bytes as the objects hold.
// Errors: tb.Fatalf when a pack cannot be encoded, written or listed, or
// when the directory does not end with exactly mergeBenchPacks packs.
//
// Time: O(P·S) | Space: O(S), where P is mergeBenchPacks and S the size of
// one pack, about 35 KiB.
func writeMergeBenchPacks(tb testing.TB, gitDir string) []Pack {
	tb.Helper()
	ops := PlatformOps()
	for p := 0; p < mergeBenchPacks; p++ {
		rng := rand.New(rand.NewSource(int64(p)))
		objects := make([]PackObject, mergeBenchObjects)
		for j := range objects {
			data := make([]byte, 64<<(j%8))
			rng.Read(data)
			objects[j] = PackObject{Hash: plumbing.ComputeHash(plumbing.BlobObject, data), Type: plumbing.BlobObject, Data: data}
		}
		files, err := EncodePack(objects, ops)
		if err != nil {
			tb.Fatalf("encode pack %d: %v", p, err)
		}
		if _, err := WritePackFiles(gitDir, files, false, ops); err != nil {
			tb.Fatalf("write pack %d: %v", p, err)
		}
	}
	packs, err := ListPacks(filepath.Join(gitDir, "objects", "pack"))
	if err != nil || len(packs) != mergeBenchPacks {
		tb.Fatalf("the fixture has %d packs, want %d: %v", len(packs), mergeBenchPacks, err)
	}
	return packs
}

// BenchmarkMergePacks times the merge of a compaction by itself: MergePacks
// over the 24 packs of 17 objects each that 24 small writes leave
// (writeMergeBenchPacks), as one pack of 408 objects. It does not delete
// the sources, which is the runtime's part
// (gitrepo.BenchmarkPutTxCompaction times a write that triggers the whole
// compaction).
//
// The sub-benchmarks are the two ways a merge runs: relaxed writes the
// merged pack and its index and flushes nothing (sync false); full writes
// them out and orders them before it returns (sync true, with the flush
// primitives of the platform), which is also how a merge that answers an
// ordered write runs. The benchmark times the merge as it is: how much a
// merge flushes is the code's to say, and nothing here counts its flushes.
//
// Every iteration merges the same 24 packs: the merged pack is checked on
// the first iteration (it must index every object) and removed after each,
// with the timer stopped. The benchmark reports the median and the 90th
// percentile of the merges (p50-ms, p90-ms) besides the mean, because a
// flush that stalls behind another process moves the mean and not the
// median, and its allocations, which do not depend on the disk.
// bench/gate.conf runs it (50x): the performance gate compares it with the
// base.
func BenchmarkMergePacks(b *testing.B) {
	for _, mode := range []struct {
		name string
		sync bool
	}{{"relaxed", false}, {"full", true}} {
		b.Run(mode.name, func(b *testing.B) {
			ctx := context.Background()
			gitDir := b.TempDir()
			packs := writeMergeBenchPacks(b, gitDir)
			ops := PlatformOps() // one table for every merge, as a runtime holds one
			latencies := make([]time.Duration, b.N)
			b.ReportAllocs()
			b.ResetTimer()
			for i := range latencies {
				start := time.Now()
				base, err := MergePacks(ctx, gitDir, packs, mode.sync, ops)
				latencies[i] = time.Since(start)
				b.StopTimer()
				if err != nil {
					b.Fatalf("MergePacks: %v", err)
				}
				if i == 0 {
					entries, _, err := packread.ReadIndexEntries(base + ".idx")
					if err != nil || len(entries) != mergeBenchPacks*mergeBenchObjects {
						b.Fatalf("the merged pack indexes %d objects, want %d: %v", len(entries), mergeBenchPacks*mergeBenchObjects, err)
					}
				}
				for _, ext := range []string{".pack", ".idx"} {
					if err := os.Remove(base + ext); err != nil {
						b.Fatalf("remove the merged pack: %v", err)
					}
				}
				b.StartTimer()
			}
			b.StopTimer()
			sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
			at := func(q float64) float64 {
				return float64(latencies[int(q*float64(len(latencies)-1))].Microseconds()) / 1000
			}
			b.ReportMetric(at(0.5), "p50-ms")
			b.ReportMetric(at(0.9), "p90-ms")
		})
	}
}

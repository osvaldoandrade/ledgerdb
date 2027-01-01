package gitrepo

import (
	"context"
	"fmt"
	"math/rand"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// TestACompactionNeverDeletesThePackItMade repeats a compaction whose merged
// pack is in place while every pack it replaces is still there, which is what
// a process that dies between the two steps leaves, or a system that refuses
// the deletions. The packs merged again, the first merged pack among them,
// give that very pack, name included: a pack is named by its content. Were it
// then deleted with the packs it replaces, the only copy of its objects would
// go with it. Whether the second compaction comes by itself or with a large
// write, git verifies the repository and every document reads.
func TestACompactionNeverDeletesThePackItMade(t *testing.T) {
	t.Parallel()
	for _, large := range []bool{false, true} {
		t.Run(fmt.Sprintf("large write %v", large), func(t *testing.T) {
			rt := requireGit(t)
			ctx := context.Background()
			repoDir := t.TempDir()
			store := rt.NewStore(repoDir, StoreOptions{Durability: domain.DurabilityFull})
			if err := store.Init(ctx); err != nil {
				t.Fatal(err)
			}
			merged := false
			failRemovals(t, rt, func(string) bool { merged = true; return true })
			writes := 0
			for ; !merged; writes++ {
				if writes > 2*objstore.CompactTriggerPacks {
					t.Fatalf("no compaction in %d writes", writes)
				}
				writeDocs(t, ctx, store, 1, fmt.Sprintf("doc%d", writes))
			}
			rt.hooks.removePackFile = nil

			ids := make([]string, 0, writes+1)
			for i := range writes {
				ids = append(ids, fmt.Sprintf("doc%d-0", i))
			}
			if large {
				text := make([]byte, 200_000) // too random to deflate below the packs before it
				for i := range text {
					text[i] = 'a' + byte(rand.Intn(26))
				}
				put := newTestPutService(repoDir, store, domain.HistoryModeAppend)
				if _, err := put.Put(ctx, "users", "large", []byte(`{"text":"`+string(text)+`"}`)); err != nil {
					t.Fatal(err)
				}
				ids = append(ids, "large")
			}
			for range 2 {
				if err := rt.compactPacksIfDue(ctx, repoDir, objstore.ResolveGitDir(repoDir), true); err != nil {
					t.Fatal(err)
				}
			}

			if packs := gittest.PackFilesIn(t, repoDir, "pack-*.pack"); len(packs) == 0 || len(packs) >= objstore.CompactTriggerPacks {
				t.Errorf("%d packs are left, want the merged one and few more", len(packs))
			}
			gitFsck(t, rt, repoDir, "--full", "--strict")
			fresh := requireGit(t).NewStore(repoDir, StoreOptions{})
			for _, id := range ids {
				stream := domain.StreamPath(domain.StreamLayoutSharded, "users", id)
				if txs, err := fresh.LoadStreamTxs(ctx, stream); err != nil || len(txs) != 1 {
					t.Errorf("%s: %d transactions, %v; want its one", id, len(txs), err)
				}
			}
		})
	}
}

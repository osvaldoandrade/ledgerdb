package gitrepo

import (
	"context"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// TestCompactionUnderFullDurabilityOrdersItsPackBeforeTheSourcesGo runs the
// inline compaction of a repository whose write is made at each durability,
// and pins what the merge flushes and when, against the deletion of the
// packs it replaces. Every other compaction test writes at relaxed
// durability, or checks only that a synced merge issued a barrier.
//
// What the code does today: a merge is as durable as the write that
// triggered it. After a full or an ordered write it writes out its pack and
// its index, orders them with a barrier ahead of the renames, writes out the
// pack directory and issues one more barrier through the pack in place, all
// of it before the first source is deleted, and nothing after: the device is
// not flushed for the merge (no "flush" event), at either level, and the
// deletions are not flushed at all. After a relaxed write it flushes
// nothing. In every case the sources are gone, the packs are below the
// trigger again, no temporary file is left, and every revision of every
// document reads back, through the cached handle and through a new one.
//
// Open decision, not a verdict: whether every pack merge should flush the
// device (and so whether a merge after a full-durability write should end
// with a flush of the directory, as the write itself does) is with the
// owner. This test pins the behaviour as it is, so that a change of it is
// made on purpose; it does not say the behaviour is right.
func TestCompactionUnderFullDurabilityOrdersItsPackBeforeTheSourcesGo(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	// What a merge that syncs flushes, in order, each while every source is
	// still there; a write flushes before it and is cut off (see below).
	synced := []string{
		"write out ./objects/pack/tmp_pack_* sources there",
		"write out ./objects/pack/tmp_idx_* sources there",
		"barrier ./objects/pack/tmp_idx_* sources there",
		"write out dir ./objects/pack sources there",
		"barrier ./objects/pack/pack-<merged>.pack sources there",
	}
	// The name of the merged pack is the checksum of its content.
	merged := regexp.MustCompile(`pack-[0-9a-f*]+\.pack`)
	for _, c := range []struct {
		durability domain.Durability
		merge      []string
	}{
		{domain.DurabilityFull, synced},
		{domain.DurabilityOrdered, synced},
		{domain.DurabilityRelaxed, nil},
	} {
		t.Run(string(c.durability), func(t *testing.T) {
			t.Parallel()
			rt := newTestRuntime(t)
			_, repoPath := compactionRepo(t, rt)
			// The handle names the git directory with its links resolved.
			repo, err := filepath.EvalSymlinks(repoPath)
			if err != nil {
				t.Fatal(err)
			}
			sources := gittest.PackFilesIn(t, repoPath, "pack-*.pack")
			var deleting atomic.Bool
			rt.hooks.removePackFile = func(string) error {
				deleting.Store(true)
				return nil
			}
			log := flushLog{dry: true, state: func() string {
				if deleting.Load() {
					return "sources going"
				}
				return "sources there"
			}}
			log.install(rt)

			// One write at the durability of the case makes the compaction
			// due, and runs it inline before it returns.
			writeDocs(t, ctx, rt.NewStore(repoPath, StoreOptions{Durability: c.durability}), 1, "due")
			if !deleting.Load() {
				t.Fatal("the write did not compact: no pack was deleted")
			}
			// The flushes of the merge follow those of the write, whose last
			// one goes through the directory of the ref.
			events := log.take(repo)
			merge := events
			for i, event := range events {
				events[i] = merged.ReplaceAllString(event, "pack-<merged>.pack")
				if strings.Contains(event, "./refs/heads") {
					merge = events[i+1:]
				}
			}
			gittest.EqualStrings(t, "flushes of the merge", merge, c.merge)
			for _, event := range merge {
				if strings.HasPrefix(event, "flush ") {
					t.Fatalf("the merge flushed the device: %q", event)
				}
			}

			left := gittest.PackFilesIn(t, repoPath, "pack-*.pack")
			for _, source := range sources {
				for _, pack := range left {
					if pack == source {
						t.Fatalf("the source %s is still there after the merge", filepath.Base(source))
					}
				}
			}
			if len(left) >= objstore.CompactTriggerPacks {
				t.Fatalf("%d packs after the compaction, want fewer than %d", len(left), objstore.CompactTriggerPacks)
			}
			if staged := gittest.StagedTempFiles(t, repoPath); len(staged) != 0 {
				t.Fatalf("temporary files left behind: %v", staged)
			}
			store := rt.NewStore(repoPath, StoreOptions{})
			for _, fresh := range []bool{false, true} {
				if fresh {
					rt.invalidateRepo(repoPath)
				}
				revisions := 0
				for _, id := range []string{"seed-0", "seed-1", "seed-2", "seed-3", "seed-4", "seed-5", "seed-6", "due-0"} {
					txs, err := store.LoadStreamTxs(ctx, domain.StreamPath(domain.StreamLayoutSharded, "users", id))
					if err != nil {
						t.Fatalf("read %s after the merge (new handle: %v): %v", id, fresh, err)
					}
					revisions += len(txs)
				}
				if revisions != objstore.CompactTriggerPacks {
					t.Fatalf("%d revisions read back (new handle: %v), want the %d that were written", revisions, fresh, objstore.CompactTriggerPacks)
				}
			}
			gitFsckIfAvailable(t, rt, repoPath)
		})
	}
}

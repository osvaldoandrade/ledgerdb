package gitrepo

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// TestRefFlushFailureIsReportedAsCommittedNotLost fails the device flush
// that follows the move of main. In full durability, which promises that an
// acknowledged write survives a power loss, the write must not be
// acknowledged: PutTx returns an error that says the write is committed and
// its durability unknown, which matches no error a caller retries, and the
// document is there. The error used to be dropped, so the write was
// acknowledged as durable. Ordered and relaxed durability promise no device
// flush and are unchanged.
func TestRefFlushFailureIsReportedAsCommittedNotLost(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	flushFailed := errors.New("device flush failed")
	for _, durability := range []domain.Durability{domain.DurabilityFull, domain.DurabilityOrdered, domain.DurabilityRelaxed} {
		t.Run(string(durability), func(t *testing.T) {
			t.Parallel()
			rt := newTestRuntime(t)
			repo := t.TempDir()
			store := rt.NewStore(repo, StoreOptions{Durability: durability})
			if err := store.Init(ctx); err != nil {
				t.Fatal(err)
			}
			rt.durability.fullDir = func(string) error { return flushFailed }

			tx := putTxDoc("a", 1)
			write := buildTxWrite(t, domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID), tx)
			_, err := store.PutTx(ctx, write)
			if got := charHead(t, store, "a"); got != write.TxHash {
				t.Fatalf("head of the document after the write = %q, want %q: the ref moved before the flush", got, write.TxHash)
			}
			if durability != domain.DurabilityFull {
				if err != nil {
					t.Fatalf("PutTx in %s durability, which flushes no device: %v", durability, err)
				}
				return
			}
			const prefix = "update main ref: write committed, durability unknown: the ref moved but its flush to disk failed: flush "
			if !errors.Is(err, errDurabilityUnknown) || !errors.Is(err, flushFailed) || !strings.HasPrefix(err.Error(), prefix) {
				t.Fatalf("PutTx whose final flush failed: %v; want errDurabilityUnknown wrapping the cause, %q...", err, prefix)
			}
			if errors.Is(err, domain.ErrRefChanged) || errors.Is(err, domain.ErrHeadChanged) {
				t.Fatalf("the error invites a retry of a write that is committed: %v", err)
			}
			// The write was applied once: sent again, it finds its own
			// transaction as the head of the stream.
			if _, err := store.PutTx(ctx, write); err != domain.ErrHeadChanged {
				t.Fatalf("the same write again: %v; want domain.ErrHeadChanged", err)
			}
			// A ref moved outside a write reports it the same way.
			err = rt.updateRefCAS(repo, refUpdate{Name: "refs/ledgerdb/verified", Next: hashOf(1)})
			if got, readErr := readRefValue(repo, "refs/ledgerdb/verified"); !errors.Is(err, errDurabilityUnknown) || readErr != nil || got != hashOf(1) {
				t.Fatalf("updateRefCAS whose final flush failed: %v, ref %s (%v); want errDurabilityUnknown and the ref moved", err, got, readErr)
			}
		})
	}
}

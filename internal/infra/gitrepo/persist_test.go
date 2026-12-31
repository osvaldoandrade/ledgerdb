package gitrepo

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// TestPolicyWriteMakesTheDirectoryItCreatesDurable pins what a policy
// written into a collection directory that does not exist flushes: under
// full durability the directories that got a new entry by its creation are
// written out before the device is flushed through the collection's own, as
// the schema's write does for the directories it creates, so that a power
// loss cannot keep policy.json and lose the directory it is in. Below full
// nothing changes: the file is flushed before its rename and no directory
// is. A second write, into the directory that is now there, is the write of
// `collection apply --enforce-schema` and pays for no directory.
func TestPolicyWriteMakesTheDirectoryItCreatesDurable(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const fresh, temp = "./collections/fresh", "./collections/fresh/.policy-*.json"
	for _, tc := range []struct {
		durability   domain.Durability
		first, again []string
	}{
		{domain.DurabilityFull,
			[]string{"write out " + temp, "barrier " + temp, "write out dir ./collections", "write out dir .", "flush dir " + fresh},
			[]string{"write out " + temp, "barrier " + temp, "flush dir " + fresh}},
		{domain.DurabilityOrdered, []string{"flush file " + temp}, []string{"flush file " + temp}},
		{domain.DurabilityRelaxed, []string{"flush file " + temp}, []string{"flush file " + temp}},
	} {
		t.Run(string(tc.durability), func(t *testing.T) {
			t.Parallel()
			rt := newTestRuntime(t)
			log := flushLog{dry: true}
			log.install(rt)
			repo := t.TempDir()
			store := rt.NewStore(repo, StoreOptions{Durability: tc.durability})
			for n, want := range [][]string{tc.first, tc.again} {
				if err := store.WriteCollectionPolicy(ctx, "fresh", domain.CollectionPolicy{EnforceSchema: n == 0}); err != nil {
					t.Fatalf("write %d: %v", n+1, err)
				}
				if got := log.take(repo); !slices.Equal(got, want) {
					t.Fatalf("write %d flushed\n %q, want\n %q", n+1, got, want)
				}
			}
		})
	}

	// A directory that cannot be written out fails the write before the
	// device is flushed, worded as the flush of the policy's directory is.
	rt := newTestRuntime(t)
	failed := errors.New("writeout failed")
	flushed := false
	rt.durability.Dir = func(string) error { return failed }
	rt.durability.FullDir = func(string) error { flushed = true; return nil }
	repo := t.TempDir()
	err := rt.NewStore(repo, StoreOptions{}).WriteCollectionPolicy(ctx, "fresh", domain.CollectionPolicy{})
	if !errors.Is(err, failed) || err.Error() != "sync collection policy: writeout failed" || flushed {
		t.Fatalf("a parent that cannot be written out: %v, device flushed %v; want %q and no flush of the device", err, flushed, "sync collection policy: writeout failed")
	}
	if _, err := os.Stat(filepath.Join(repo, "collections", "fresh", "policy.json")); err != nil {
		t.Fatalf("the policy is not in place after the failed flush: %v", err)
	}
}

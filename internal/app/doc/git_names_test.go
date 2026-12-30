package doc

import (
	"context"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/memstore"
)

// Tests of the one name a put refuses and the other use cases take: a
// collection named as git names its own directory (domain.IsGitDirName).

// TestPutRefusesACollectionNamedAsTheGitDirectory checks that a put into a
// collection git takes for its own directory (".git" and the spellings
// that resolve to it) is domain.ErrInvalidCollectionName, itself, before
// any port is called: the store would write the document under a tree
// entry that neither git nor the git adapter's reader of trees then reads,
// so the write was acknowledged and the document gone, `integrity verify`
// and `stats` failed on the whole repository, and a host that checks the
// objects it receives refused the push. The earlier checks of a put keep
// their place before it, and a name that only looks like one is written as
// before.
func TestPutRefusesACollectionNamedAsTheGitDirectory(t *testing.T) {
	ctx := context.Background()
	doc := []byte(`{"a":1}`)
	untouched := NewPutService("repo", Ports{Write: charUntouchedStore{t}}, charPutCodecs(), domain.StreamLayoutSharded, domain.HistoryModeAppend, Options{})
	for _, name := range []string{".git", ".GIT", " .git ", "git~1", ".git.", ".git . .", ".git:x", ".g\u200cit", "\ufeff.git"} {
		if result, err := untouched.Put(ctx, name, "u1", doc); err != domain.ErrInvalidCollectionName || result != (chain.PutResult{}) {
			t.Errorf("Put into %q = %+v, %v; want domain.ErrInvalidCollectionName", name, result, err)
		}
	}
	// The checks of every use case come first, in their order.
	for _, tc := range []struct {
		repo, docID string
		payload     []byte
		want        error
	}{
		{"repo", " ", doc, domain.ErrDocIDRequired},
		{"repo", "u1", nil, domain.ErrMissingPayload},
		{"", "u1", doc, domain.ErrRepoPathRequired},
	} {
		service := NewPutService(tc.repo, Ports{Write: charUntouchedStore{t}}, charPutCodecs(), "", "", Options{})
		if _, err := service.Put(ctx, ".git", tc.docID, tc.payload); err != tc.want {
			t.Errorf("Put(%q, .git, %q, %q) = %v, want %v", tc.repo, tc.docID, tc.payload, err, tc.want)
		}
	}
	for _, name := range []string{".gitx", ".github", "git", "git~2", ".git.x", "x.git", ".g\u200cit."} {
		store := &charStore{}
		service := NewPutService("repo", Ports{Write: store}, charPutCodecs(), domain.StreamLayoutSharded, domain.HistoryModeAppend, Options{})
		if _, err := service.Put(ctx, name, "u1", doc); err != nil || len(store.written) != 1 || store.written[0].Tx.Collection != name {
			t.Errorf("Put into %q = %v, %d write(s); want one write", name, err, len(store.written))
		}
	}
}

// TestOnlyAPutRefusesTheGitDirectoryName checks that the other use cases
// take the name as they always did, so what they answered for such a
// collection does not change: each one reaches the store, and reports what
// the store says of a document it does not hold, domain.ErrDocNotFound.
func TestOnlyAPutRefusesTheGitDirectoryName(t *testing.T) {
	ctx := context.Background()
	for name, call := range map[string]func(store *memstore.Store) error{
		"get": func(store *memstore.Store) error {
			_, err := newGet(store).Get(ctx, ".git", "u1")
			return err
		},
		"log": func(store *memstore.Store) error {
			_, err := newLog(store).Log(ctx, ".git", "u1")
			return err
		},
		"log page": func(store *memstore.Store) error {
			_, err := newLog(store).LogPaginated(ctx, ".git", "u1", LogOptions{})
			return err
		},
		"patch": func(store *memstore.Store) error {
			_, err := newPatch(store).Patch(ctx, ".git", "u1", []byte(`[]`))
			return err
		},
		"delete": func(store *memstore.Store) error {
			_, err := NewDeleteService("repo", Ports{Read: store, Write: store}, charDeleteCodecs(), domain.StreamLayoutSharded, domain.HistoryModeAppend).Delete(ctx, ".git", "u1")
			return err
		},
		"revert": func(store *memstore.Store) error {
			_, err := newRevert(store, store).Revert(ctx, ".git", "u1", RevertOptions{TxID: "01TX"})
			return err
		},
	} {
		if err := call(memstore.New()); err != domain.ErrDocNotFound {
			t.Errorf("%s in a collection named .git = %v, want domain.ErrDocNotFound, as before", name, err)
		}
	}
}

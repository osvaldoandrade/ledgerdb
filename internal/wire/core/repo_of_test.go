package core

import (
	"context"
	"testing"
)

// TestRepoOfIsTheRepoOfItsStore checks that the Repo an owner makes from a
// store it keeps is the one Process.Repo made around that store: the same
// value, whose use cases read what those of the other wrote, on the same
// repository and with the codecs of the same process. The SDK's client
// builds each of its use cases on such a value.
func TestRepoOfIsTheRepoOfItsStore(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	p := NewProcess()
	defer p.Close()
	made, manifest := newTestRepo(t, p)

	again := p.RepoOf(made.Store, made.repoPath)
	if again != made {
		t.Fatalf("RepoOf = %+v, want the Repo of the store, %+v", again, made)
	}
	put, err := again.PutService(manifest.StreamLayout, manifest.HistoryMode).Put(ctx, "users", "u1", []byte(`{"a":1}`))
	if err != nil {
		t.Fatalf("Put through the Repo of the store: %v", err)
	}
	if doc, err := made.GetService(manifest.StreamLayout).Get(ctx, "users", "u1"); err != nil || doc.TxHash != put.TxHash {
		t.Fatalf("Get through the Repo that made the store = %+v, %v; want the document, tx %s", doc, err, put.TxHash)
	}
}

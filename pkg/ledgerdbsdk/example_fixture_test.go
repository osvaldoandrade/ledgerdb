package ledgerdbsdk_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/pkg/ledgerdbsdk"
)

// exampleRepo makes the repository ExampleOpen runs on, in a temporary
// directory of its own: a new bare repository without remote and without
// db.yaml, as Store.Init leaves it, holding the document task_0001 of tasks,
// written through a client that is closed again. It returns the path of the
// repository and the function that removes the directory.
//
// It panics, after removing the directory, when a step fails: an example
// has no *testing.T to fail, and without its repository it has nothing to
// show.
// Why a file of its own: godoc shows the body of ExampleOpen alone only as
// long as its file declares nothing else.
// Why a git runtime of its own for Init: the one of the SDK is not exported,
// and creating a repository opens no handle that a runtime would keep.
//
// Time: O(1) | Space: O(1): a fixed set of directories and files, and one
// write.
func exampleRepo() (repoPath string, remove func()) {
	dir, err := os.MkdirTemp("", "ledgerdb-example-")
	if err != nil {
		panic(fmt.Sprintf("example repository: %v", err))
	}
	remove = func() { _ = os.RemoveAll(dir) }
	repoPath = filepath.Join(dir, "ledger.git")
	if err := seedExampleRepo(repoPath); err != nil {
		remove()
		panic(fmt.Sprintf("example repository: %v", err))
	}
	return repoPath, remove
}

// seedExampleRepo creates the repository of exampleRepo at repoPath and
// writes its document.
//
// Errors: those of Store.Init, New, Put and Close, each named by its step.
//
// Time: O(1) | Space: O(1), as exampleRepo.
func seedExampleRepo(repoPath string) error {
	ctx := context.Background()
	if err := gitrepo.NewRuntime().NewStore(repoPath, gitrepo.StoreOptions{}).Init(ctx); err != nil {
		return fmt.Errorf("init: %w", err)
	}
	client, err := ledgerdbsdk.New(ledgerdbsdk.DefaultConfig(repoPath))
	if err != nil {
		return fmt.Errorf("new: %w", err)
	}
	if _, err := client.Put(ctx, "tasks", "task_0001", []byte(`{"title":"write the example","done":false}`)); err != nil {
		_ = client.Close()
		return fmt.Errorf("put: %w", err)
	}
	if err := client.Close(); err != nil {
		return fmt.Errorf("close: %w", err)
	}
	return nil
}

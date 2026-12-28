package repo

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// fakeStatusStore is a StatusStore that counts the calls and returns the
// scripted status and err. Like the store it stands for, it is bound to one
// repository, so no call names one.
type fakeStatusStore struct {
	calls  int
	status domain.RepoStatus
	err    error
}

// LoadStatus counts the call and returns the scripted status and err.
func (f *fakeStatusStore) LoadStatus(ctx context.Context) (domain.RepoStatus, error) {
	f.calls++
	return f.status, f.err
}

// TestStatusRequiresPath checks that a service bound to a blank path refuses
// it with domain.ErrRepoPathRequired.
func TestStatusRequiresPath(t *testing.T) {
	svc := NewStatusService(" ", &fakeStatusStore{})
	_, err := svc.Status(context.Background())
	if !errors.Is(err, domain.ErrRepoPathRequired) {
		t.Fatalf("expected ErrRepoPathRequired, got %v", err)
	}
}

// TestStatusNormalizesPath checks that the status names the absolute path
// the driver made of "repo" and bound the service to, whatever the store
// said, and that the store is asked once. (The name is kept from when the
// service resolved the path itself; the driver resolves it now, and
// internal/cli pins that.)
func TestStatusNormalizesPath(t *testing.T) {
	store := &fakeStatusStore{status: domain.RepoStatus{Path: "from the store"}}
	expected, err := filepath.Abs("repo")
	if err != nil {
		t.Fatalf("failed to build abs path: %v", err)
	}
	svc := NewStatusService(expected, store)

	status, err := svc.Status(context.Background())
	if err != nil {
		t.Fatalf("Status returned error: %v", err)
	}

	if status.Path != expected || store.calls != 1 {
		t.Fatalf("expected path %q from one store call, got %q from %d", expected, status.Path, store.calls)
	}
}

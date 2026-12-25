package repo

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/paths"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// fakeStatusStore is a StatusStore that keeps the path it was asked about
// and returns the scripted status and err.
type fakeStatusStore struct {
	calledPath string
	status     domain.RepoStatus
	err        error
}

// LoadStatus keeps path and returns the scripted status and err.
func (f *fakeStatusStore) LoadStatus(ctx context.Context, path string) (domain.RepoStatus, error) {
	f.calledPath = path
	return f.status, f.err
}

// TestStatusRequiresPath checks that a blank path is refused with
// paths.ErrRepoPathRequired.
func TestStatusRequiresPath(t *testing.T) {
	svc := NewStatusService(&fakeStatusStore{})
	_, err := svc.Status(context.Background(), " ")
	if !errors.Is(err, paths.ErrRepoPathRequired) {
		t.Fatalf("expected ErrRepoPathRequired, got %v", err)
	}
}

// TestStatusNormalizesPath checks that the store is asked about the
// absolute path.
func TestStatusNormalizesPath(t *testing.T) {
	store := &fakeStatusStore{}
	svc := NewStatusService(store)

	_, err := svc.Status(context.Background(), "repo")
	if err != nil {
		t.Fatalf("Status returned error: %v", err)
	}

	expected, err := filepath.Abs("repo")
	if err != nil {
		t.Fatalf("failed to build abs path: %v", err)
	}

	if store.calledPath != expected {
		t.Fatalf("expected path %q, got %q", expected, store.calledPath)
	}
}

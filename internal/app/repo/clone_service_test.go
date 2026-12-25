package repo

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
)

// fakeCloner is a Cloner that keeps the URL and the path of the last call
// and returns err; empty fields mean it was not called.
type fakeCloner struct {
	calledURL  string
	calledPath string
	err        error
}

// Clone keeps its arguments and returns err.
func (f *fakeCloner) Clone(ctx context.Context, url, path string) error {
	f.calledURL = url
	f.calledPath = path
	return f.err
}

// TestCloneRequiresURL checks that a blank URL is refused with
// ErrRepoURLRequired.
func TestCloneRequiresURL(t *testing.T) {
	svc := NewCloneService(&fakeCloner{})
	err := svc.Clone(context.Background(), " ", "")
	if !errors.Is(err, ErrRepoURLRequired) {
		t.Fatalf("expected ErrRepoURLRequired, got %v", err)
	}
}

// TestCloneUsesProvidedPath checks that an explicit path reaches the cloner
// made absolute.
func TestCloneUsesProvidedPath(t *testing.T) {
	cloner := &fakeCloner{}
	svc := NewCloneService(cloner)

	if err := svc.Clone(context.Background(), "https://example.com/repo.git", "target"); err != nil {
		t.Fatalf("Clone returned error: %v", err)
	}

	expected, err := filepath.Abs("target")
	if err != nil {
		t.Fatalf("failed to build abs path: %v", err)
	}

	if cloner.calledPath != expected {
		t.Fatalf("expected path %q, got %q", expected, cloner.calledPath)
	}
}

// TestCloneDefaultsPathFromURL checks that, without a path, the clone goes
// into the directory named after the URL without its ".git".
func TestCloneDefaultsPathFromURL(t *testing.T) {
	cloner := &fakeCloner{}
	svc := NewCloneService(cloner)

	if err := svc.Clone(context.Background(), "https://example.com/ledgerdb.git", ""); err != nil {
		t.Fatalf("Clone returned error: %v", err)
	}

	expected, err := filepath.Abs("ledgerdb")
	if err != nil {
		t.Fatalf("failed to build abs path: %v", err)
	}

	if cloner.calledPath != expected {
		t.Fatalf("expected path %q, got %q", expected, cloner.calledPath)
	}
}

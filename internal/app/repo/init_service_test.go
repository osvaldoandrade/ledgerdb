package repo

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// fakeClock is a Clock that reports now, the creation time of the manifest
// init writes.
type fakeClock struct {
	now time.Time
}

// Now returns the clock's instant.
func (f fakeClock) Now() time.Time {
	return f.now
}

// fakeRepoStore is a Store that logs the order of its calls ("init",
// "manifest", "remote"), keeps the arguments of each, and fails a call
// whose error a test sets. Like the store it stands for, it is bound to one
// repository, so no call names one. Not safe for concurrent use.
type fakeRepoStore struct {
	manifest    domain.Manifest
	remoteName  string
	remoteURL   string
	initErr     error
	manifestErr error
	remoteErr   error
	calls       []string
}

// Init logs the call and returns initErr.
func (f *fakeRepoStore) Init(ctx context.Context) error {
	f.calls = append(f.calls, "init")
	return f.initErr
}

// WriteManifest logs the call, keeps manifest (also when it fails) and
// returns manifestErr.
func (f *fakeRepoStore) WriteManifest(ctx context.Context, manifest domain.Manifest) error {
	f.calls = append(f.calls, "manifest")
	f.manifest = manifest
	return f.manifestErr
}

// SetRemote logs the call, keeps its arguments and returns remoteErr.
func (f *fakeRepoStore) SetRemote(ctx context.Context, name, url string) error {
	f.calls = append(f.calls, "remote")
	f.remoteName = name
	f.remoteURL = url
	return f.remoteErr
}

// TestInitDefaultsName checks that a repository created without a name is
// named after the directory the service is bound to (the absolute path a
// driver makes of "repo"), and that the manifest is dated by the clock.
func TestInitDefaultsName(t *testing.T) {
	store := &fakeRepoStore{}
	now := time.Date(2026, 1, 11, 9, 0, 0, 0, time.UTC)
	repoPath, err := filepath.Abs("repo")
	if err != nil {
		t.Fatalf("failed to build abs path: %v", err)
	}
	svc := NewInitService(repoPath, InitPorts{Store: store, Clock: fakeClock{now: now}})

	if err := svc.Init(context.Background(), InitOptions{}); err != nil {
		t.Fatalf("Init returned error: %v", err)
	}

	expectedBase := filepath.Base(repoPath)
	if store.manifest.Name != expectedBase {
		t.Fatalf("expected manifest name %q, got %q", expectedBase, store.manifest.Name)
	}
	if !store.manifest.CreatedAt.Equal(now) {
		t.Fatalf("expected CreatedAt %v, got %v", now, store.manifest.CreatedAt)
	}
}

// TestInitUsesProvidedName checks that a name given in the options becomes
// the name in the manifest.
func TestInitUsesProvidedName(t *testing.T) {
	store := &fakeRepoStore{}
	now := time.Date(2026, 1, 11, 9, 0, 0, 0, time.UTC)
	svc := NewInitService("repo", InitPorts{Store: store, Clock: fakeClock{now: now}})

	if err := svc.Init(context.Background(), InitOptions{Name: "ledgerdb"}); err != nil {
		t.Fatalf("Init returned error: %v", err)
	}

	if store.manifest.Name != "ledgerdb" {
		t.Fatalf("expected manifest name %q, got %q", "ledgerdb", store.manifest.Name)
	}
}

// TestInitRequiresPath checks that a service bound to a blank path refuses
// it with domain.ErrRepoPathRequired.
func TestInitRequiresPath(t *testing.T) {
	store := &fakeRepoStore{}
	svc := NewInitService("  ", InitPorts{Store: store, Clock: fakeClock{now: time.Now().UTC()}})

	err := svc.Init(context.Background(), InitOptions{Name: "ledgerdb"})
	if !errors.Is(err, domain.ErrRepoPathRequired) {
		t.Fatalf("expected ErrRepoPathRequired, got %v", err)
	}
}

// TestInitStopsOnInitError checks that a repository that cannot be created
// gets no manifest, and that the store's error reaches the caller.
func TestInitStopsOnInitError(t *testing.T) {
	initErr := errors.New("init failed")
	store := &fakeRepoStore{initErr: initErr}
	svc := NewInitService("repo", InitPorts{Store: store, Clock: fakeClock{now: time.Now().UTC()}})

	err := svc.Init(context.Background(), InitOptions{Name: "ledgerdb"})
	if !errors.Is(err, initErr) {
		t.Fatalf("expected init error, got %v", err)
	}
	if len(store.calls) != 1 || store.calls[0] != "init" {
		t.Fatalf("expected only init call, got %v", store.calls)
	}
}

// TestInitSetsRemote checks that a remote URL in the options is added, after
// the manifest, as the remote "origin".
func TestInitSetsRemote(t *testing.T) {
	store := &fakeRepoStore{}
	svc := NewInitService("repo", InitPorts{Store: store, Clock: fakeClock{now: time.Now().UTC()}})

	err := svc.Init(context.Background(), InitOptions{Name: "ledgerdb", RemoteURL: "https://github.com/org/repo.git"})
	if err != nil {
		t.Fatalf("Init returned error: %v", err)
	}
	if len(store.calls) != 3 || store.calls[2] != "remote" {
		t.Fatalf("expected init, manifest, remote calls, got %v", store.calls)
	}
	if store.remoteName != "origin" {
		t.Fatalf("expected remote name origin, got %s", store.remoteName)
	}
	if store.remoteURL != "https://github.com/org/repo.git" {
		t.Fatalf("expected remote URL to be set")
	}
}

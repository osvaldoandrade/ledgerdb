package objstore

import (
	"errors"
	"fmt"
	"testing"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/storage"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// TestRefChangedErrorsMatchTheDomain pins that every lost compare-and-swap
// on a ref this package returns matches domain.ErrRefChanged, which drivers
// classify as a retryable conflict, and still matches go-git's
// storage.ErrReferenceHasChanged, which the CAS loops of this package test
// for, with its text unchanged. Drivers used to match go-git's error
// directly; a gap here would turn a retryable conflict into an internal
// error.
func TestRefChangedErrorsMatchTheDomain(t *testing.T) {
	t.Parallel()
	goGit := fmt.Errorf("update tracking ref: %w", storage.ErrReferenceHasChanged)
	cases := []struct {
		name string
		err  error
		text string
	}{
		{"cause of the package's own CAS failures", ErrRefChanged, "reference has changed concurrently"},
		{"ref lock held by another writer", ErrRefLocked, "reference has changed concurrently: ref is locked by another writer"},
		{"go-git's failure from fetch or push", RefChanged(goGit), "update tracking ref: reference has changed concurrently"},
		{"wrapped again by a caller", fmt.Errorf("fetch git repo: %w", RefChanged(goGit)), "fetch git repo: update tracking ref: reference has changed concurrently"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if !errors.Is(tc.err, domain.ErrRefChanged) {
				t.Errorf("does not match domain.ErrRefChanged: %v", tc.err)
			}
			if !errors.Is(tc.err, storage.ErrReferenceHasChanged) {
				t.Errorf("does not match storage.ErrReferenceHasChanged: %v", tc.err)
			}
			if got := tc.err.Error(); got != tc.text {
				t.Errorf("text %q, want %q", got, tc.text)
			}
		})
	}
}

// TestRefChangedLeavesOtherErrorsAlone pins that RefChanged only marks
// go-git's ref-changed failures: nil stays nil, any other error comes back
// as the same value, and an error that already matches the domain is not
// wrapped twice.
func TestRefChangedLeavesOtherErrorsAlone(t *testing.T) {
	t.Parallel()
	if err := RefChanged(nil); err != nil {
		t.Fatalf("refChanged(nil) = %v", err)
	}
	other := errors.New("connection refused")
	if err := RefChanged(other); err != other {
		t.Fatalf("refChanged(other) = %v, want the same value", err)
	}
	if err := RefChanged(ErrRefChanged); err != ErrRefChanged {
		t.Fatalf("refChanged(errRefChanged) = %#v, want the same value", err)
	}
}

// TestUpdateRefCASMismatchMatchesTheDomain pins the compare-and-swap of a
// real ref: when the ref is not at the expected value, the error names the
// ref and both values, as it always did, and matches domain.ErrRefChanged.
func TestUpdateRefCASMismatchMatchesTheDomain(t *testing.T) {
	t.Parallel()
	gitDir := t.TempDir()
	name := plumbing.ReferenceName("refs/heads/main")
	first := plumbing.NewHash("1111111111111111111111111111111111111111")
	if err := UpdateRef(gitDir, RefUpdate{Name: name, Expected: plumbing.ZeroHash, Next: first, Message: "test"}, PlatformOps()); err != nil {
		t.Fatalf("create ref: %v", err)
	}
	stale := plumbing.NewHash("2222222222222222222222222222222222222222")
	err := UpdateRef(gitDir, RefUpdate{Name: name, Expected: stale, Next: stale, Message: "test"}, PlatformOps())
	if !errors.Is(err, domain.ErrRefChanged) || !errors.Is(err, storage.ErrReferenceHasChanged) {
		t.Fatalf("mismatch error %v: want both domain.ErrRefChanged and storage.ErrReferenceHasChanged", err)
	}
	want := "reference has changed concurrently: refs/heads/main is at " + first.String() + ", expected " + stale.String()
	if err.Error() != want {
		t.Fatalf("text %q, want %q", err.Error(), want)
	}
}

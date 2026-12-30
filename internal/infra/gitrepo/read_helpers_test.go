package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// testCommit stores a commit with parents, an empty tree and a message of
// its own in the repository at repo (through go-git, as a loose object) and
// returns its id.
func testCommit(t *testing.T, repo *git.Repository, message string, parents ...plumbing.Hash) plumbing.Hash {
	t.Helper()
	tree := repo.Storer.NewEncodedObject()
	if err := (&object.Tree{}).Encode(tree); err != nil {
		t.Fatal(err)
	}
	treeHash, err := repo.Storer.SetEncodedObject(tree)
	if err != nil {
		t.Fatal(err)
	}
	sig := object.Signature{Name: "test", Email: "test@local", When: time.Unix(1, 0).UTC()}
	obj := repo.Storer.NewEncodedObject()
	commit := &object.Commit{Author: sig, Committer: sig, Message: message, TreeHash: treeHash, ParentHashes: parents}
	if err := commit.Encode(obj); err != nil {
		t.Fatal(err)
	}
	hash, err := repo.Storer.SetEncodedObject(obj)
	if err != nil {
		t.Fatal(err)
	}
	return hash
}

// testLine stores a line of n commits on top of base (the zero hash starts a
// new root) and returns them, the oldest first.
func testLine(t *testing.T, repo *git.Repository, name string, n int, base plumbing.Hash) []plumbing.Hash {
	t.Helper()
	line := make([]plumbing.Hash, 0, n)
	for i := 0; i < n; i++ {
		var parents []plumbing.Hash
		if !base.IsZero() {
			parents = []plumbing.Hash{base}
		}
		base = testCommit(t, repo, fmt.Sprintf("%s %d", name, i), parents...)
		line = append(line, base)
	}
	return line
}

// TestAheadBehindCountsTheCommitsTheSidesDoNotShare checks the counts of
// AheadBehind on lines that fork at every distance from their tips, on two
// lines that never join, on one ref twice and on histories with a merge
// commit, against the definition: the commits reachable from one side and
// not from the other.
//
// It also checks what the lockstep walk buys. The shared history below the
// fork is not walked: here its root names a parent that does not exist, as
// in a shallow clone, and the counts still come; the walk of both sides
// whole, which AheadBehind was, failed on it ("walk exclude: object not
// found"), and still does when a merge commit makes it necessary.
func TestAheadBehindCountsTheCommitsTheSidesDoNotShare(t *testing.T) {
	t.Parallel()
	gitDir := gittest.NewBareRepo(t)
	repo, err := git.PlainOpen(gitDir)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	store := newTestRuntime(t).NewStore(gitDir, StoreOptions{})
	count := func(local, remote plumbing.Hash) (int, int, error) {
		return store.AheadBehind(ctx, local.String(), remote.String())
	}

	// A shared line whose first commit has a parent that is not there.
	shared := testLine(t, repo, "shared", 6, plumbing.NewHash(strings.Repeat("ab", 20)))
	fork := shared[len(shared)-1]
	for _, tc := range []struct{ ahead, behind int }{{0, 1}, {1, 0}, {1, 1}, {3, 0}, {0, 4}, {2, 5}, {5, 2}, {7, 7}} {
		local := append([]plumbing.Hash{fork}, testLine(t, repo, fmt.Sprintf("local %d/%d", tc.ahead, tc.behind), tc.ahead, fork)...)
		remote := append([]plumbing.Hash{fork}, testLine(t, repo, fmt.Sprintf("remote %d/%d", tc.ahead, tc.behind), tc.behind, fork)...)
		ahead, behind, err := count(local[len(local)-1], remote[len(remote)-1])
		if err != nil || ahead != tc.ahead || behind != tc.behind {
			t.Fatalf("lines %d and %d past their fork: AheadBehind = %d, %d, %v", tc.ahead, tc.behind, ahead, behind, err)
		}
	}
	// One side is an ancestor of the other, inside the shared line.
	if ahead, behind, err := count(shared[5], shared[2]); err != nil || ahead != 3 || behind != 0 {
		t.Fatalf("a tip against its third ancestor: %d, %d, %v", ahead, behind, err)
	}
	if ahead, behind, err := count(shared[2], shared[5]); err != nil || ahead != 0 || behind != 3 {
		t.Fatalf("a commit against its third descendant: %d, %d, %v", ahead, behind, err)
	}
	if ahead, behind, err := count(fork, fork); err != nil || ahead != 0 || behind != 0 {
		t.Fatalf("one commit against itself: %d, %d, %v", ahead, behind, err)
	}

	// Two lines that never join (what every commit of the amend mode is).
	one, other := testLine(t, repo, "one", 3, plumbing.ZeroHash), testLine(t, repo, "other", 5, plumbing.ZeroHash)
	if ahead, behind, err := count(one[2], other[4]); err != nil || ahead != 3 || behind != 5 {
		t.Fatalf("two lines without a common commit: %d, %d, %v; want 3, 5", ahead, behind, err)
	}

	// A merge commit on one side: counted by sets. Its second parent is a
	// line of two that the other side does not have.
	root := testLine(t, repo, "root", 2, plumbing.ZeroHash)
	side := testLine(t, repo, "side", 2, root[1])
	trunk := testLine(t, repo, "trunk", 3, root[1])
	merge := testCommit(t, repo, "merge", trunk[2], side[1])
	if ahead, behind, err := count(merge, trunk[1]); err != nil || ahead != 4 || behind != 0 {
		t.Fatalf("a merge of two commits against the second of its trunk: %d, %d, %v; want 4, 0", ahead, behind, err)
	}
	if ahead, behind, err := count(side[1], merge); err != nil || ahead != 0 || behind != 4 {
		t.Fatalf("a merged line against its merge: %d, %d, %v; want 0, 4", ahead, behind, err)
	}
	// Above the history that cannot be read, a merge still needs it all.
	broken := testCommit(t, repo, "merge above the shared line", shared[5], shared[4])
	if _, _, err := count(broken, shared[3]); err == nil || !strings.HasPrefix(err.Error(), "walk ") || !errors.Is(err, plumbing.ErrObjectNotFound) {
		t.Fatalf("a merge above a history with a missing commit: %v; want a walk that fails on it", err)
	}

	// A context that has ended stops the walk of whichever side is next.
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, _, err := aheadBehindLinear(cancelled, mustCommit(t, repo, one[2]), mustCommit(t, repo, other[4])); err == nil ||
		err.Error() != "walk from: context canceled" || !errors.Is(err, context.Canceled) {
		t.Fatalf("aheadBehindLinear under a cancelled context: %v", err)
	}
}

// mustCommit reads the commit hash of repo.
func mustCommit(t *testing.T, repo *git.Repository, hash plumbing.Hash) *object.Commit {
	t.Helper()
	commit, err := repo.CommitObject(hash)
	if err != nil {
		t.Fatal(err)
	}
	return commit
}

// TestScanStreamsTellsABaseThatIsGoneFromOneItCannotRead checks the base of
// an incremental scan, the commit recorded by the last verification. A base
// that is not in the repository is integrity.ErrBaseCommitNotFound, which
// makes the verification scan everything; so was, before, any other failure
// to read it, and a disk that failed was taken for a base that was gone. A
// base that is there and cannot be read now fails the scan with its cause.
func TestScanStreamsTellsABaseThatIsGoneFromOneItCannotRead(t *testing.T) {
	t.Parallel()
	rt := newTestRuntime(t)
	store, repo := charRepoWithDocs(t, rt, "a")
	ctx := context.Background()
	visit := func(integrityapp.StreamData) error { return nil }

	gone := strings.Repeat("cd", 20)
	_, err := store.ScanStreams(ctx, integrityapp.ScanOptions{Since: gone}, visit)
	if !errors.Is(err, integrityapp.ErrBaseCommitNotFound) || err.Error() != "base commit not found: "+gone+": object not found" {
		t.Fatalf("a base that is not there: %v", err)
	}
	// A revision go-git does not resolve is a base that is not there too,
	// whatever the reason: it names nothing, or walks off the history.
	for _, since := range []string{"no-such-ref", "main~7"} {
		if _, err := store.ScanStreams(ctx, integrityapp.ScanOptions{Since: since}, visit); !errors.Is(err, integrityapp.ErrBaseCommitNotFound) ||
			!strings.HasPrefix(err.Error(), "base commit not found: "+since+": ") {
			t.Fatalf("since %q: %v; want ErrBaseCommitNotFound", since, err)
		}
	}

	// A loose object that is there and is not one: its bytes do not inflate.
	torn := strings.Repeat("ef", 20)
	dir := filepath.Join(repo, "objects", torn[:2])
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, torn[2:]), []byte("not a zlib stream"), 0o444); err != nil {
		t.Fatal(err)
	}
	_, err = store.ScanStreams(ctx, integrityapp.ScanOptions{Since: torn}, visit)
	if err == nil || errors.Is(err, integrityapp.ErrBaseCommitNotFound) || !strings.HasPrefix(err.Error(), "resolve base commit "+torn+": ") {
		t.Fatalf("a base that cannot be read: %v; want \"resolve base commit %s: ...\" and no ErrBaseCommitNotFound", err, torn)
	}
	if errors.Unwrap(err) == nil {
		t.Fatalf("the error of a base that cannot be read does not wrap its cause: %v", err)
	}
}

// shortBlob is a blob whose reader ends before the size it declares.
type shortBlob struct{ plumbing.MemoryObject }

// Size declares one byte more than the content holds.
func (b *shortBlob) Size() int64 { return b.MemoryObject.Size() + 1 }

// TestBlobBytesReadsExactlyTheDeclaredSize checks the one read of a blob:
// its content, in a buffer of exactly the size the blob declares, an empty
// blob being an empty slice and not nil; and a blob whose content ends
// before that size is an error, not a short read taken for the whole.
func TestBlobBytesReadsExactlyTheDeclaredSize(t *testing.T) {
	t.Parallel()
	for _, content := range []string{"", "x", strings.Repeat("ledger ", 1000)} {
		obj := &plumbing.MemoryObject{}
		obj.SetType(plumbing.BlobObject)
		if _, err := obj.Write([]byte(content)); err != nil {
			t.Fatal(err)
		}
		blob, err := object.DecodeBlob(obj)
		if err != nil {
			t.Fatal(err)
		}
		data, err := blobBytes(blob)
		if err != nil || data == nil || string(data) != content || cap(data) != len(content) {
			t.Fatalf("blobBytes of %d bytes = %d bytes (cap %d, nil: %v), %v", len(content), len(data), cap(data), data == nil, err)
		}
	}
	short := &shortBlob{}
	short.SetType(plumbing.BlobObject)
	if _, err := short.Write([]byte("abc")); err != nil {
		t.Fatal(err)
	}
	blob, err := object.DecodeBlob(short)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := blobBytes(blob); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("a blob shorter than it declares: %v, want io.ErrUnexpectedEOF", err)
	}
}

// TestMainHashReadsAsGoGitDoes checks the read of refs/heads/main from its
// file against go-git's, which was the only one: for every state the ref
// can be in (loose, with or without white space, packed, symbolic, empty,
// damaged, missing), mainHash gives the commit, or the error, go-git's
// read gives.
func TestMainHashReadsAsGoGitDoes(t *testing.T) {
	t.Parallel()
	rt := newTestRuntime(t)
	_, repo := charRepoWithDocs(t, rt, "a")
	refPath := filepath.Join(repo, "refs", "heads", "main")
	written, err := os.ReadFile(refPath)
	if err != nil {
		t.Fatal(err)
	}
	commit := strings.TrimSpace(string(written))
	viaGoGit := func(repo *git.Repository) (plumbing.Hash, error) {
		ref, err := referenceShared(repo, plumbing.ReferenceName(mainRefName))
		switch {
		case errors.Is(err, plumbing.ErrReferenceNotFound):
			return plumbing.ZeroHash, domain.ErrDocNotFound
		case err != nil:
			return plumbing.ZeroHash, fmt.Errorf("read main ref: %w", err)
		}
		return ref.Hash(), nil
	}
	check := func(state string) {
		t.Helper()
		rt.invalidateRepo(repo)
		h, err := rt.take(context.Background(), repo)
		if err != nil {
			t.Fatal(err)
		}
		defer h.release()
		want, wantErr := viaGoGit(h.repo)
		got, err := mainHash(h.repo)
		if got != want || fmt.Sprint(err) != fmt.Sprint(wantErr) || errors.Is(err, domain.ErrDocNotFound) != errors.Is(wantErr, domain.ErrDocNotFound) {
			t.Errorf("%s: mainHash = %s, %v; go-git reads %s, %v", state, got, err, want, wantErr)
		}
	}
	states := []struct{ name, content string }{
		{"as written", string(written)},
		{"no newline", commit},
		{"white space around", " \t" + commit + "\r\n\n"},
		{"upper case", strings.ToUpper(commit) + "\n"},
		{"symbolic", "ref: refs/heads/other\n"},
		{"symbolic to a missing branch", "ref: refs/heads/none\n"},
		{"empty", ""},
		{"blank", " \n"},
		{"not an id", "not an object id\n"},
		{"an id and more", commit + "\n" + commit + "\n"},
		{"short", commit[:39] + "\n"},
		{"not hex", strings.Repeat("z", 40) + "\n"},
		{"a missing commit", charHashA + "\n"},
	}
	if err := os.WriteFile(filepath.Join(repo, "refs", "heads", "other"), written, 0o644); err != nil {
		t.Fatal(err)
	}
	for _, state := range states {
		if err := os.WriteFile(refPath, []byte(state.content), 0o644); err != nil {
			t.Fatal(err)
		}
		check(state.name)
	}
	if err := os.Remove(refPath); err != nil {
		t.Fatal(err)
	}
	check("missing")
	if err := os.WriteFile(filepath.Join(repo, "packed-refs"), []byte("# pack-refs with: peeled fully-peeled sorted \n"+commit+" refs/heads/main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	check("packed")
	if err := os.Mkdir(refPath, 0o755); err != nil {
		t.Fatal(err)
	}
	check("a directory in the place of the loose ref")
}

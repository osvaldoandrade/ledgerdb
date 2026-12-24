package gitrepo

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/go-git/go-git/v5"
)

type syncVanishedEntry struct{ name string }

func (e syncVanishedEntry) Name() string      { return e.name }
func (e syncVanishedEntry) IsDir() bool       { return false }
func (e syncVanishedEntry) Type() fs.FileMode { return 0 }
func (e syncVanishedEntry) Info() (fs.FileInfo, error) {
	return nil, &fs.PathError{Op: "lstat", Path: e.name, Err: fs.ErrNotExist}
}

func TestStableFileInfosSkipsVanishedEntries(t *testing.T) {
	dir := t.TempDir()
	// pack-2.pack has no index (being published, or half deleted).
	for _, name := range []string{"pack-1.idx", "pack-1.pack", "pack-2.pack"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	// A temp file renamed away between the listing and its lstat.
	entries = append(entries, syncVanishedEntry{name: "tmp_obj_123"})

	infos, err := stableFileInfos(entries)
	if err != nil {
		t.Fatalf("stableFileInfos: %v", err)
	}
	names := make([]string, 0, len(infos))
	for _, info := range infos {
		names = append(names, info.Name())
	}
	if strings.Join(names, " ") != "pack-1.idx pack-1.pack" {
		t.Fatalf("infos = %v", names)
	}

	// Entries not sorted by name: a pack before its index is still kept.
	reversed := make([]os.DirEntry, 0, len(entries))
	for i := len(entries) - 1; i >= 0; i-- {
		reversed = append(reversed, entries[i])
	}
	infos, err = stableFileInfos(reversed)
	if err != nil {
		t.Fatalf("stableFileInfos: %v", err)
	}
	names = names[:0]
	for _, info := range infos {
		names = append(names, info.Name())
	}
	if strings.Join(names, " ") != "pack-1.pack pack-1.idx" {
		t.Fatalf("infos of unsorted entries = %v", names)
	}
}

func TestOpenStableRepoBareAndWorktree(t *testing.T) {
	bare := t.TempDir()
	if _, err := git.PlainInit(bare, true); err != nil {
		t.Fatal(err)
	}
	repo, err := openStableRepo(bare)
	if err != nil {
		t.Fatalf("open bare: %v", err)
	}
	if _, err := repo.Worktree(); !errors.Is(err, git.ErrIsBareRepository) {
		t.Fatalf("bare repository opened with a worktree: %v", err)
	}
	if dir, err := gitDirOf(repo); err != nil || !samePath(dir, bare) {
		t.Fatalf("git dir = %q (%v), want %q", dir, err, bare)
	}

	checkout := t.TempDir()
	if _, err := git.PlainInit(checkout, false); err != nil {
		t.Fatal(err)
	}
	repo, err = openStableRepo(checkout)
	if err != nil {
		t.Fatalf("open checkout: %v", err)
	}
	if _, err := repo.Worktree(); err != nil {
		t.Fatalf("checkout opened without worktree: %v", err)
	}
	if dir, _ := gitDirOf(repo); !samePath(dir, filepath.Join(checkout, ".git")) {
		t.Fatalf("git dir = %q", dir)
	}

	if _, err := openStableRepo(filepath.Join(t.TempDir(), "missing")); !errors.Is(err, git.ErrRepositoryNotExists) {
		t.Fatalf("expected ErrRepositoryNotExists, got %v", err)
	}
}

// syncTestFakeGit installs a git executable that records its environment and stdin,
// writes to stdout and stderr, and exits with the given script tail.
func syncTestFakeGit(t *testing.T, stdout, stderr string, exitCode int) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("shell-script fake git is unix only")
	}
	dir := t.TempDir()
	record := filepath.Join(dir, "record")
	script := "#!/bin/sh\n" +
		"echo \"prompt=$GIT_TERMINAL_PROMPT gcm=$GCM_INTERACTIVE args=$*\" > '" + record + "'\n" +
		"cat >> '" + record + ".stdin'\n" +
		"printf '%s' '" + stdout + "'\n" +
		"printf '%s' '" + stderr + "' >&2\n" +
		"exit " + string(rune('0'+exitCode)) + "\n"
	if err := os.WriteFile(filepath.Join(dir, "git"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("GIT_TERMINAL_PROMPT", "1")
	return record
}

// syncTestCaptureStdio swaps os.Stdin (with pending data) and os.Stdout for
// pipes and returns what was written to stdout.
func syncTestCaptureStdio(t *testing.T, fn func()) string {
	t.Helper()
	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stdinW.WriteString("secret-from-parent-stdin\n"); err != nil {
		t.Fatal(err)
	}
	_ = stdinW.Close()
	oldIn, oldOut := os.Stdin, os.Stdout
	os.Stdin, os.Stdout = stdinR, stdoutW
	defer func() { os.Stdin, os.Stdout = oldIn, oldOut }()

	fn()

	_ = stdoutW.Close()
	data, _ := io.ReadAll(stdoutR)
	_ = stdoutR.Close()
	_ = stdinR.Close()
	return string(data)
}

func TestPushWithSystemGitNeverPromptsNorWritesProcessStdio(t *testing.T) {
	record := syncTestFakeGit(t, "To remote\n", "fatal: Authentication failed", 1)

	var err error
	leaked := syncTestCaptureStdio(t, func() {
		err = pushWithSystemGit(context.Background(), t.TempDir())
	})
	if err == nil || !strings.Contains(err.Error(), "fatal: Authentication failed") {
		t.Fatalf("error must carry git's stderr, got %v", err)
	}
	if errors.Is(err, errPushRejected) {
		t.Fatalf("auth failure classified as a rejection: %v", err)
	}
	if leaked != "" {
		t.Fatalf("git output leaked to the process stdout: %q", leaked)
	}
	got, readErr := os.ReadFile(record)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if !strings.Contains(string(got), "prompt=0") || !strings.Contains(string(got), "gcm=never") {
		t.Fatalf("prompts not disabled: %s", got)
	}
	if !strings.Contains(string(got), "push --porcelain origin refs/heads/main:refs/heads/main") {
		t.Fatalf("unexpected push arguments: %s", got)
	}
	if stdin, _ := os.ReadFile(record + ".stdin"); len(stdin) != 0 {
		t.Fatalf("git read the parent's stdin: %q", stdin)
	}
}

func TestPushWithSystemGitClassifiesRejection(t *testing.T) {
	syncTestFakeGit(t, "To remote\n!\trefs/heads/main:refs/heads/main\t[rejected] (fetch first)\nDone\n", "error: failed to push some refs", 1)
	err := pushWithSystemGit(context.Background(), t.TempDir())
	if !errors.Is(err, errPushRejected) {
		t.Fatalf("expected errPushRejected, got %v", err)
	}
}

func TestPushWithSystemGitSuccess(t *testing.T) {
	syncTestFakeGit(t, "To remote\n=\trefs/heads/main:refs/heads/main\t[up to date]\nDone\n", "", 0)
	if err := pushWithSystemGit(context.Background(), t.TempDir()); err != nil {
		t.Fatalf("pushWithSystemGit: %v", err)
	}
}

func TestIsPushRejection(t *testing.T) {
	cases := map[string]bool{
		"non-fast-forward update: refs/heads/main":                                     true,
		"remote ref refs/heads/main required to be abc but is def":                     true,
		"command error on refs/heads/main: failed to update ref":                       true,
		"command error on refs/heads/main: cannot lock ref 'refs/heads/main': is at x": true,
		"command error on refs/heads/main: protected branch hook declined":             false,
		"authentication required":                                                      false,
	}
	for msg, want := range cases {
		if got := isPushRejection(errors.New(msg)); got != want {
			t.Errorf("isPushRejection(%q) = %t, want %t", msg, got, want)
		}
	}
}

// samePath compares paths after resolving symlinks (macOS /var is a link to
// /private/var, and go-billy may report either form).
func samePath(a, b string) bool {
	ra, errA := filepath.EvalSymlinks(a)
	rb, errB := filepath.EvalSymlinks(b)
	if errA != nil || errB != nil {
		return filepath.Clean(a) == filepath.Clean(b)
	}
	return ra == rb
}

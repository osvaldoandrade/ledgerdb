//go:build scale

package scale

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

// endingContext is a context that ends by itself: its Err cancels it on the
// looks-th call. Generate looks at its context once before every commit, so
// such a context ends in the middle of the stream, at the same commit every
// time, where a timer would end it wherever the machine happened to be.
//
// Concurrency: for one goroutine, the generator's; Done and Value are the
// embedded context's, which os/exec watches from its own goroutine.
type endingContext struct {
	context.Context
	cancel func()
	looks  int
}

// Err cancels the context on its looks-th call, and returns the error of
// the embedded context: nil before, context.Canceled from then on.
func (c *endingContext) Err() error {
	if c.looks--; c.looks == 0 {
		c.cancel()
	}
	return c.Context.Err()
}

// openDescriptors returns how many file descriptors the process has open,
// from /dev/fd, the directory macOS and Linux list them in. Reading the
// directory opens one more, which is counted every time.
//
// Time: O(d) | Space: O(d), where d is the number of open descriptors.
func openDescriptors(t *testing.T) int {
	t.Helper()
	entries, err := os.ReadDir("/dev/fd")
	if err != nil {
		t.Fatalf("list open descriptors: %v", err)
	}
	return len(entries)
}

// fakeGit puts a shell script named git, with the given body, first on PATH
// for the rest of the test, so that the fast-import Generate starts is that
// script. The init of a repository runs no git.
//
// Time: O(1) | Space: O(1): one file.
func fakeGit(t *testing.T, body string) {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "git"), []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

// TestScaleGenerateLeavesNoProcessBehind checks every way Generate fails
// once its fast-import runs: the context ends between two commits; git dies
// while the stream is written, so a write hits a closed pipe; git reads the
// whole stream and then fails. Each time Generate must return the error
// that stopped it, and by then the process must have been waited for (the
// test process has no child left: wait4 answers ECHILD) and the pipe closed
// (no more open descriptors than before). A generator that only returned
// left a zombie, the goroutine of os/exec watching its context, and the
// write end of the pipe, on every failed run.
//
// The name starts with TestScale so that the nightly job, which runs
// `-run TestScale`, runs it too. It needs git on PATH for the first two
// runs, and a shell for the scripts that stand in for git.
func TestScaleGenerateLeavesNoProcessBehind(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary required")
	}
	// A run that succeeds first: it checks the path that must keep working,
	// and lets the runtime open what it opens once (its poller), so the
	// counts below compare like with like.
	small := Profile{Name: "errors", Days: 1, CommitsPerDay: 40, PayloadScale: 0.01, Seed: 1}
	if _, err := Generate(context.Background(), filepath.Join(t.TempDir(), "repo"), small); err != nil {
		t.Fatalf("Generate: %v", err)
	}

	// Enough commits for the stream to pass the 1 MiB buffer many times, so
	// a git that does not read fails a write, not the last flush.
	long := Profile{Name: "errors", Days: 1, CommitsPerDay: 400, PayloadScale: 0.2, Seed: 1}
	for _, tc := range []struct {
		name string
		git  string // the body of the script that stands in for git; the real one when empty
		ends int    // the look at which the context ends; never when zero
		want func(error) bool
		text string
	}{
		{name: "the context ends between two commits", ends: 60,
			want: func(err error) bool { return errors.Is(err, context.Canceled) }, text: "context.Canceled"},
		{name: "git dies and a write hits the closed pipe", git: "exit 3",
			want: func(err error) bool { return errors.Is(err, syscall.EPIPE) }, text: "a broken pipe"},
		{name: "git reads the stream and fails", git: "cat >/dev/null\nexit 3",
			want: func(err error) bool {
				var exit *exec.ExitError
				return errors.As(err, &exit) && exit.ExitCode() == 3 && strings.HasPrefix(err.Error(), "fast-import: ")
			}, text: `"fast-import: exit status 3"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.git != "" {
				fakeGit(t, tc.git)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.ends > 0 {
				ctx = &endingContext{Context: ctx, cancel: cancel, looks: tc.ends}
			}
			before := openDescriptors(t)

			_, err := Generate(ctx, filepath.Join(t.TempDir(), "repo"), long)

			if !tc.want(err) {
				t.Fatalf("Generate returned %v, want %s", err, tc.text)
			}
			var status syscall.WaitStatus
			if pid, err := syscall.Wait4(-1, &status, syscall.WNOHANG, nil); !errors.Is(err, syscall.ECHILD) {
				t.Fatalf("a child process was left behind (wait4 returned %d, %v): Generate did not wait for fast-import", pid, err)
			}
			if after := openDescriptors(t); after > before {
				t.Fatalf("%d descriptors open after the failure, %d before: Generate leaked a pipe", after, before)
			}
		})
	}
}

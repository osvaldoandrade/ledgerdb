//go:build darwin || linux

package ledgerdbsdk

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

// hostTestPackFiles returns how many descriptors of the process are open on
// a file of the pack directory of the bare repository at repo. It tells a
// descriptor by the file it is open on, the device and the inode fstat
// gives, so nothing else the test binary has open is counted. /dev/fd is
// the directory macOS and Linux list the descriptors in.
//
// Time: O(p + d) | Space: O(p), where p is the number of files in the pack
// directory and d the number of open descriptors.
func hostTestPackFiles(t *testing.T, repo string) int {
	t.Helper()
	type file struct{ dev, ino uint64 }
	dir := filepath.Join(repo, "objects", "pack")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("list the pack directory: %v", err)
	}
	packs := make(map[file]bool, len(entries))
	for _, entry := range entries {
		var st syscall.Stat_t
		if err := syscall.Stat(filepath.Join(dir, entry.Name()), &st); err != nil {
			t.Fatalf("stat %s: %v", entry.Name(), err)
		}
		packs[file{uint64(st.Dev), uint64(st.Ino)}] = true
	}
	descriptors, err := os.ReadDir("/dev/fd")
	if err != nil {
		t.Fatalf("list open descriptors: %v", err)
	}
	open := 0
	for _, entry := range descriptors {
		fd, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}
		var st syscall.Stat_t
		if syscall.Fstat(fd, &st) == nil && packs[file{uint64(st.Dev), uint64(st.Ino)}] {
			open++
		}
	}
	return open
}

// TestThePackFilesCloseAMinuteAfterTheLastClient follows the pack files a
// process keeps open through the life of its clients, on the clock of a
// synctest bubble, so no time is waited for. A read opens them, and they
// stay open while a client is open, however long; when the last client
// closes they stay open for the grace, which a client made meanwhile calls
// off; and a grace after the last client closed they are closed, with the
// process still usable: the next operations open what they need again.
//
// The files are seen as descriptors of the test process that are open on a
// file of the pack directory. A process that embedded the SDK kept them
// open until it ended, whatever its clients did.
func TestThePackFilesCloseAMinuteAfterTheLastClient(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		h, cfg := hostTestRepo(t)
		open := func() *Client {
			t.Helper()
			client, err := newClient(h, cfg)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			return client
		}
		read := func(client *Client, id, want string) {
			t.Helper()
			if doc, err := client.Get(ctx, "users", id); err != nil || string(doc.Payload) != want {
				t.Fatalf("Get users/%s = %s, %v; want %s", id, doc.Payload, err, want)
			}
		}
		after := func(d time.Duration) int {
			t.Helper()
			time.Sleep(d)
			synctest.Wait()
			return hostTestPackFiles(t, cfg.RepoPath)
		}

		first := open()
		if _, err := first.Put(ctx, "users", "u1", []byte(`{"a":1}`)); err != nil {
			t.Fatalf("Put: %v", err)
		}
		h.Close() // a new handle on the pack of the write: the read below opens it
		read(first, "u1", `{"a":1}`)
		held := hostTestPackFiles(t, cfg.RepoPath)
		if held == 0 {
			t.Fatal("no pack file is open after a read: the test sees nothing")
		}

		if got := after(10 * idleGrace); got != held {
			t.Fatalf("%d pack files open with a client open for ten graces, want %d", got, held)
		}
		if err := first.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if got := after(idleGrace - time.Second); got != held {
			t.Fatalf("%d pack files open a second before the grace has passed, want %d: they closed early", got, held)
		}
		second := open() // calls the closing off
		if got := after(10 * idleGrace); got != held {
			t.Fatalf("%d pack files open ten graces after a client was made, want %d: the closing was not called off", got, held)
		}
		if err := second.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if got := after(idleGrace - time.Second); got != held {
			t.Fatalf("%d pack files open a second before the grace of the last client has passed, want %d", got, held)
		}
		if got := after(time.Second); got != 0 {
			t.Fatalf("%d pack files open a grace after the last client closed, want none", got)
		}

		// The process works on: a document written now is read from the
		// pack of its write, which opens.
		third := open()
		if _, err := third.Put(ctx, "users", "u2", []byte(`{"a":2}`)); err != nil {
			t.Fatalf("Put after the files closed: %v", err)
		}
		read(third, "u1", `{"a":1}`)
		read(third, "u2", `{"a":2}`)
		if got := hostTestPackFiles(t, cfg.RepoPath); got == 0 {
			t.Fatal("no pack file is open after a write and two reads of a new client")
		}
		if err := third.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})
}

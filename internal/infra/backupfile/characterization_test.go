package backupfile

// Characterization tests of the archive file (work package C5 of
// docs/refactor/PLAN.md), moved here from
// internal/app/dr/archive_characterization_test.go in S2 together with the
// code they pin: every step of writing the archive file (create the temporary
// file, write, flush, sync, close) and the size check of a copied source.
// They drive the backup use case through Files, with the failures injected
// through its createTemp seam; the fixtures they share with the dr
// characterization tests, which are in another package (the repository of
// the fixed scenario, the bundler, the instants of the clock, the checks of
// an error and of a directory), come from internal/testutil/backupfix.
//
// Every identifier of the characterization files starts with "char" so they
// merge without duplicate declarations with any other test file of the
// package.

import (
	"archive/tar"
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/dr"
	"github.com/osvaldoandrade/ledgerdb/internal/buildinfo"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/backupfix"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
)

// charBackupService builds the backup use case of the repository at
// repoDir over files, which it binds to the same repository as a composition
// root does, with a bundler that writes payload and no sidecar snapshotter.
func charBackupService(repoDir string, payload []byte, files Files, clock dr.Clock) *dr.BackupService {
	files.RepoPath = repoDir
	return dr.NewBackupService(repoDir, dr.BackupPorts{Bundler: &backupfix.Bundler{Payload: payload}, Files: files, Clock: clock}, buildinfo.ResolvedVersion())
}

// charIncompressible returns n bytes that deflate cannot shrink, the same on
// every run: the high bytes of a xorshift sequence with a fixed seed.
//
// Time: O(n) | Space: O(n).
func charIncompressible(n int) []byte {
	out := make([]byte, n)
	state := uint64(0x9e3779b97f4a7c15)
	for i := range out {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		out[i] = byte(state >> 32)
	}
	return out
}

// TestCharBackupArchiveFileFailures pins the error of every step of writing
// the archive file (create the temporary file, write, flush, sync, close) and
// that each wraps its cause, leaves the previous archive alone and removes the
// temporary file. The temporary file is created in the directory of the
// destination and named <destination>.*.tmp. These steps are the "temp file
// then rename" contract the archive port keeps since S2.
func TestCharBackupArchiveFileFailures(t *testing.T) {
	clock := fakes.Clock{At: backupfix.ClockTime}
	small := func(repoDir string, files Files) *dr.BackupService {
		return charBackupService(repoDir, []byte(backupfix.BundlePayload), files, clock)
	}

	t.Run("temporary file cannot be created", func(t *testing.T) {
		createErr := errors.New("no inodes left")
		var gotDir, gotPattern, wantDir string
		err := backupfix.FailedBackup(t, context.Background(), dr.BackupOptions{}, func(repoDir, outDir string) *dr.BackupService {
			wantDir = outDir
			return small(repoDir, Files{createTemp: func(dir, pattern string) (archiveFile, error) {
				gotDir, gotPattern = dir, pattern
				return nil, createErr
			}})
		})
		backupfix.AssertErr(t, err, "create backup temp file: no inodes left", createErr)
		if gotDir != wantDir || gotPattern != "backup.tar.gz.*.tmp" {
			t.Fatalf("temporary file asked in %q as %q, want %q and backup.tar.gz.*.tmp", gotDir, gotPattern, wantDir)
		}
	})

	t.Run("write fails while entries are streamed", func(t *testing.T) {
		// More incompressible data than the write buffer holds, so the
		// buffer is flushed, and fails, while the bundle is being copied.
		payload := charIncompressible(3 * archiveWriteBuffer)
		err := backupfix.FailedBackup(t, context.Background(), dr.BackupOptions{}, func(repoDir, _ string) *dr.BackupService {
			return charBackupService(repoDir, payload, Files{createTemp: faultyCreateTemp(func(f *faultyFile) { f.failWriteAfter = archiveWriteBuffer + 1 })}, clock)
		})
		backupfix.AssertErr(t, err, "archive repo.bundle: injected write failure: no space left on device")
	})

	t.Run("write fails when the stream is flushed", func(t *testing.T) {
		// A small archive reaches the file in one write, after the tar and
		// gzip streams were finished in memory.
		err := backupfix.FailedBackup(t, context.Background(), dr.BackupOptions{}, func(repoDir, _ string) *dr.BackupService {
			return small(repoDir, Files{createTemp: faultyCreateTemp(func(f *faultyFile) { f.failWriteAfter = 64 })})
		})
		backupfix.AssertErr(t, err, "write backup archive: injected write failure: no space left on device")
	})

	t.Run("sync fails", func(t *testing.T) {
		syncErr := errors.New("injected EIO on fsync")
		err := backupfix.FailedBackup(t, context.Background(), dr.BackupOptions{}, func(repoDir, _ string) *dr.BackupService {
			return small(repoDir, Files{createTemp: faultyCreateTemp(func(f *faultyFile) { f.syncErr = syncErr })})
		})
		backupfix.AssertErr(t, err, "sync backup archive: injected EIO on fsync", syncErr)
	})

	t.Run("close fails", func(t *testing.T) {
		closeErr := errors.New("injected EDQUOT on close")
		err := backupfix.FailedBackup(t, context.Background(), dr.BackupOptions{}, func(repoDir, _ string) *dr.BackupService {
			return small(repoDir, Files{createTemp: faultyCreateTemp(func(f *faultyFile) { f.closeErr = closeErr })})
		})
		backupfix.AssertErr(t, err, "close backup archive: injected EDQUOT on close", closeErr)
	})
}

// TestCharCopyEntrySizeChange pins the two errors of a source whose size
// changes while it is archived. The size was already promised in the tar
// header, so the backup fails instead of recording a torn copy; the messages
// tell an operator which way the file moved.
func TestCharCopyEntrySizeChange(t *testing.T) {
	cases := []struct {
		name string
		data string
		size int64
		want string
	}{
		{"shrank", "short", 10, "archive repo.bundle: source shrank while being archived (5 of 10 bytes)"},
		{"grew", "longer than declared", 4, "archive repo.bundle: source grew while being archived"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tw := tar.NewWriter(io.Discard)
			file, err := copyEntry(context.Background(), tw, "repo.bundle", strings.NewReader(tc.data), tc.size, backupfix.CreatedAt)
			backupfix.AssertErr(t, err, tc.want)
			if file != (dr.BackupFile{}) {
				t.Fatalf("a failed copy returned %+v", file)
			}
		})
	}
}

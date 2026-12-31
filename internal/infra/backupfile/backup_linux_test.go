//go:build linux

package backupfile

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/testutil/backupfix"
)

// TestRepoFilesRefusesAFileThatIsNotTheSizeItReports drives the copy of the
// repository files over regular files whose bytes are not the size they
// report, which Linux has at fixed paths: a file of /proc reports no bytes
// and holds some, as a file that grew between its stat and its read; an
// attribute of /sys reports a page and holds a line, as one that shrank.
// Linked into migrations/, each fails the backup. The copy once took the
// short read for the whole file, and never looked past the size: it
// archived the first as an empty migration.
func TestRepoFilesRefusesAFileThatIsNotTheSizeItReports(t *testing.T) {
	name := func(rel string) (string, error) { return "repo/" + rel, nil }
	for _, tc := range []struct {
		path string
		grew bool
		want string
	}{
		{"/proc/self/status", true, "archive repo/migrations/0001_live.json: source grew while being archived"},
		{"/sys/class/net/lo/mtu", false, "archive repo/migrations/0001_live.json: source shrank while being archived"},
	} {
		info, err := os.Stat(tc.path)
		data, readErr := os.ReadFile(tc.path)
		if err != nil || readErr != nil || !info.Mode().IsRegular() || (int64(len(data)) > info.Size()) != tc.grew || int64(len(data)) == info.Size() {
			t.Logf("%s is not a regular file of another size than it reports here (%v, %v): left out", tc.path, err, readErr)
			continue
		}
		repoDir := t.TempDir()
		backupfix.WriteFile(t, filepath.Join(repoDir, "db.yaml"), "version: 2\n")
		if err := os.MkdirAll(filepath.Join(repoDir, "migrations"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(tc.path, filepath.Join(repoDir, "migrations", "0001_live.json")); err != nil {
			t.Fatal(err)
		}
		sources, err := Files{RepoPath: repoDir}.RepoFiles(context.Background(), []string{"db.yaml", "migrations"}, name, 1<<20)
		if err == nil || sources != nil || len(err.Error()) < len(tc.want) || err.Error()[:len(tc.want)] != tc.want {
			t.Errorf("RepoFiles over %s (%d bytes reported, %d held) = %+v, %v; want %q", tc.path, info.Size(), len(data), sources, err, tc.want)
		}
	}
}

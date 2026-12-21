package dr

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"
)

// repoArchiveRoots are the repository files git does not track that a usable
// restore needs: the manifest (layout, history mode, applied migrations),
// collection schemas and index specs, and migration files.
var repoArchiveRoots = []string{"db.yaml", "collections", "migrations"}

// isRestorableRepoFile reports whether rel (slash-separated, relative to the
// repository directory) belongs to repoArchiveRoots. Anything else under
// repo/ is refused: writing e.g. hooks/ or config into a git directory from an
// archive would let a crafted backup run code or redirect remotes.
func isRestorableRepoFile(rel string) bool {
	return rel == "db.yaml" ||
		strings.HasPrefix(rel, "collections/") ||
		strings.HasPrefix(rel, "migrations/")
}

// checkEntryName rejects archive names that could escape the directory they
// are extracted into or mean different things on different systems: absolute
// names, "." or ".." elements, empty elements, backslashes (a separator on
// Windows) and NUL. Names the current OS cannot represent as a local path
// (for example reserved device names on Windows) are rejected too. Backup
// applies the same rule so it never writes an archive restore would refuse.
func checkEntryName(name string) error {
	if !fs.ValidPath(name) || name == "." {
		return fmt.Errorf("unsafe entry name %q", name)
	}
	if strings.ContainsAny(name, "\\\x00") {
		return fmt.Errorf("unsafe entry name %q", name)
	}
	if _, err := filepath.Localize(name); err != nil {
		return fmt.Errorf("entry name %q is not a valid local path: %w", name, err)
	}
	return nil
}

// sidecarEntryName returns the archive name for the sidecar snapshot. The base
// name of the source is kept for operators who extract the archive by hand.
func sidecarEntryName(sidecarPath string) string {
	name := path.Join(SidecarDirName, filepath.Base(sidecarPath))
	if checkEntryName(name) != nil || path.Dir(name) != SidecarDirName {
		return path.Join(SidecarDirName, "index.db")
	}
	return name
}

// contextReader stops a long copy (multi-GB bundles) when ctx is canceled.
type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (c *contextReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}

// syncDir flushes a directory entry (a rename) to stable storage. It is best
// effort: Windows cannot fsync directories (NTFS journals metadata itself).
func syncDir(dir string) {
	if runtime.GOOS == "windows" {
		return
	}
	d, err := os.Open(dir)
	if err != nil {
		return
	}
	_ = d.Sync()
	_ = d.Close()
}

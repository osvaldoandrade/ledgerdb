package dr

import (
	"fmt"
	"path"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// The rules of the archive format that backup and restore share. They are
// pure functions of names: the file adapter applies them through the ports
// and never decides them itself.

// repoArchiveRoots are the repository files git does not track that a usable
// restore needs: the manifest (layout, history mode, applied migrations),
// collection schemas and index specs, and migration files. Backup reads and
// archives them in this order, the manifest first: a migration records
// itself there last, so the manifest, read before the other roots are even
// listed, never names a migration whose files the later listings miss (see
// BackupService.stageSources).
// Read-only: an array, so that no caller can grow or reslice it.
var repoArchiveRoots = [...]string{domain.ManifestFileName, "collections", "migrations"}

// repoCopyLimit bounds what a backup holds in memory of the files under
// repoArchiveRoots, which it copies before it bundles the repository: far
// more than the configuration of a repository weighs (db.yaml, schemas,
// index lists and migrations are kilobytes). The roots are directories of
// the user all the same, where a file of any size may lie: one that does not
// fit is archived from disk when the archive is written, outside the copy.
const repoCopyLimit = 64 << 20

// isRestorableRepoFile reports whether rel (slash-separated, relative to the
// repository directory) belongs to repoArchiveRoots. Anything else under
// repo/ is refused: writing e.g. hooks/ or config into a git directory from an
// archive would let a crafted backup run code or redirect remotes. A
// directory named db.yaml is walked by backup like the other roots, but only
// the file db.yaml is restorable: such an archive is refused (pinned as is).
func isRestorableRepoFile(rel string) bool {
	return rel == domain.ManifestFileName ||
		strings.HasPrefix(rel, "collections/") ||
		strings.HasPrefix(rel, "migrations/")
}

// checkEntryName rejects archive names that could escape the directory they
// are extracted into or mean different things on different systems: absolute
// names, "." or ".." elements, empty elements, backslashes (a separator on
// Windows), NUL and invalid UTF-8. Names the current OS cannot represent as a
// local path (for example reserved device names on Windows) are rejected too.
// Backup applies the same rule so it never writes an archive restore would
// refuse.
//
// Errors: one for a name the rule refuses on every system, another, which
// wraps the cause, for a name only this system cannot represent; both quote
// the name. Neither wraps a sentinel: restore wraps them in
// ErrInvalidBackup, backup reports them under the file they name.
//
// Time: O(n) | Space: O(1), where n is the length of name.
func checkEntryName(name string) error {
	if !validPath(name) || strings.ContainsAny(name, "\\\x00") {
		return fmt.Errorf("unsafe entry name %q", name)
	}
	if _, err := filepath.Localize(name); err != nil {
		return fmt.Errorf("entry name %q is not a valid local path: %w", name, err)
	}
	return nil
}

// validPath reports whether name is a valid io/fs path other than ".": valid
// UTF-8, not empty, and made of elements that are neither empty, "." nor
// "..", so that it neither starts nor ends with a slash. It is fs.ValidPath,
// which this package may not import, with "." refused as checkEntryName
// refuses it.
//
// Time: O(n) | Space: O(1), where n is the length of name.
func validPath(name string) bool {
	if !utf8.ValidString(name) {
		return false
	}
	for {
		elem, rest, more := strings.Cut(name, "/")
		if elem == "" || elem == "." || elem == ".." {
			return false
		}
		if !more {
			return true
		}
		name = rest
	}
}

// repoEntryName is the entry name of a repository file: repo/<rel>, where rel
// is its slash-separated path relative to the repository. It refuses, with
// the error of checkEntryName, a name restore would refuse.
//
// Time: O(n) | Space: O(n), where n is the length of rel.
func repoEntryName(rel string) (string, error) {
	name := path.Join(BackupRepoDir, rel)
	return name, checkEntryName(name)
}

// sidecarEntryName returns the archive name for the sidecar snapshot. The base
// name of the source is kept for operators who extract the archive by hand;
// a base name that is not one safe path element becomes index.db.
//
// Time: O(n) | Space: O(n), where n is the length of sidecarPath.
func sidecarEntryName(sidecarPath string) string {
	name := path.Join(SidecarDirName, filepath.Base(sidecarPath))
	if checkEntryName(name) != nil || path.Dir(name) != SidecarDirName {
		return path.Join(SidecarDirName, "index.db")
	}
	return name
}

// InvalidBackupf returns ErrInvalidBackup followed by the formatted reason,
// "invalid backup archive: <reason>": the one form of every error about an
// archive that fails a check, here and in the file adapter, which reports
// the archives it cannot read with it.
//
// Guarantees: errors.Is matches ErrInvalidBackup, and the cause of the
// reason as well when format wraps it with %w: an archive that cannot be
// read because its file cannot (an I/O error of the medium) is still told
// apart from one that is damaged. The text is the same with %w as with %v.
// Concurrency: pure; safe from any goroutine.
// Why the cause may stay in the chain: the CLI classes an error by the
// first sentinel of its table the error matches, and none of the causes
// formatted here (those of gzip, tar, JSON and the file system) is in a
// class before this sentinel's own.
// Why two calls of fmt.Errorf: the inner one takes format and args as they
// are, so go vet checks every caller's verbs as it checks fmt.Errorf's.
//
// Time: O(n) | Space: O(n), where n is the length of the message.
func InvalidBackupf(format string, args ...any) error {
	return fmt.Errorf("%w: %w", ErrInvalidBackup, fmt.Errorf(format, args...))
}

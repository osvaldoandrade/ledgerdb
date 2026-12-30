package dr

import (
	"context"
	"fmt"
	"time"

	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
)

// The ports of the two services. The git adapter (internal/infra/gitrepo)
// implements the bundle ports, internal/infra the sidecar snapshot and the
// file side, internal/platform the clock, and a verify use case of
// internal/app/integrity, through IntegrityVerifierFunc, the verifier. An
// implementation must be safe for the concurrent use its caller makes of
// the service.
//
// The ports of BackupService are bound to the repository the service is
// bound to (the composition root builds both from the one path the driver
// resolved), so none of their methods takes a repository path. The ports of
// RestoreService take the paths a call decides, the target and the directory
// the repository is built in: a restore creates the repository it writes, so
// nothing can be bound to it beforehand.

// Bundler writes the git side of a backup.
type Bundler interface {
	// Bundle writes at bundlePath, which does not exist yet, a git bundle of
	// every ref of the repository the bundler is bound to and every object
	// they reach.
	Bundle(ctx context.Context, bundlePath string) error
}

// BundleRestorer restores the git side of a backup into a fresh bare
// repository, and forgets a repository a restore moved or removed.
type BundleRestorer interface {
	// RestoreBundle initialises a bare repository at repoPath, which is
	// absent or an empty directory, and pulls every ref from bundlePath into
	// it. repoPath is the private directory a restore builds in, never its
	// target. It may leave a partial repository behind when it fails: the
	// restore then removes the directory.
	RestoreBundle(ctx context.Context, bundlePath, repoPath string) error
	// ForgetRepo drops what the restorer keeps for repoPath (the git adapter
	// caches repository handles per path, and a handle keeps pack files
	// open), so that the directory can be moved or deleted (on Windows an
	// open file blocks both) and a long-lived process (serve, SDK) never
	// reuses a handle for a directory that is gone or holds other data. It
	// cannot fail, and may be called again for a path it forgot; a restorer
	// that keeps nothing does nothing.
	ForgetRepo(repoPath string)
}

// SidecarSnapshotter copies the SQLite sidecar for a backup.
type SidecarSnapshotter interface {
	// SnapshotTo copies the possibly live database at srcPath into a
	// standalone, transactionally consistent database file at dstPath, which
	// must not exist.
	SnapshotTo(ctx context.Context, srcPath, dstPath string) error
}

// SidecarSnapshotFunc adapts a function such as sqliteindex.SnapshotTo to
// SidecarSnapshotter.
type SidecarSnapshotFunc func(ctx context.Context, srcPath, dstPath string) error

// SnapshotTo calls f with its arguments and returns f's error as it is; it
// is as safe for concurrent use as f.
//
// Time: O(1) | Space: O(1), beyond the cost of f.
func (f SidecarSnapshotFunc) SnapshotTo(ctx context.Context, srcPath, dstPath string) error {
	return f(ctx, srcPath, dstPath)
}

// IntegrityVerifier verifies the integrity of a repository; Restore runs a
// deep verify to fail fast when the imported history is broken.
type IntegrityVerifier interface {
	// Verify checks the repository at repoPath, the directory a restore
	// built it in, as integrity.VerifyService does, and reports broken
	// streams as issues, not as an error.
	Verify(ctx context.Context, repoPath string, opts integrityapp.VerifyOptions) (integrityapp.VerifyResult, error)
}

// IntegrityVerifierFunc adapts a function to IntegrityVerifier. A verify
// use case is bound to one repository and a restore decides where it builds
// only when it runs, so the composition root passes a function that builds,
// for the directory it is given, a verify use case bound to it and runs it.
type IntegrityVerifierFunc func(ctx context.Context, repoPath string, opts integrityapp.VerifyOptions) (integrityapp.VerifyResult, error)

// Verify calls f with its arguments and returns f's result and error as
// they are; it is as safe for concurrent use as f.
//
// Time: O(1) | Space: O(1), beyond the cost of f.
func (f IntegrityVerifierFunc) Verify(ctx context.Context, repoPath string, opts integrityapp.VerifyOptions) (integrityapp.VerifyResult, error) {
	return f(ctx, repoPath, opts)
}

// Clock returns the current time; tests inject a fixed or scripted one.
type Clock interface {
	Now() time.Time
}

// BackupPorts are the ports of a BackupService, bound to its repository: the
// bundler of the git side, the snapshotter of the sidecar, the file side and
// the clock that dates the archive.
//
// Why named fields: four ports of one constructor read better by name.
type BackupPorts struct {
	Bundler Bundler
	// Snapshotter may be nil when sidecar backups are not needed; requesting
	// one then fails.
	Snapshotter SidecarSnapshotter
	Files       BackupFiles
	Clock       Clock
}

// RestorePorts are the ports of a RestoreService: each takes the paths a
// call decides, the target and the directory the repository is built in.
//
// Why named fields: four ports of one constructor read better by name.
type RestorePorts struct {
	Restorer BundleRestorer
	Verifier IntegrityVerifier
	Files    RestoreFiles
	Clock    Clock
}

// The file side of backup and restore. These ports carry what the use cases
// want done with files, never how: internal/infra/backupfile implements them
// with tar, gzip, temporary files and renames, and the use cases keep every
// decision (what an archive holds, which entries are refused, where each one
// goes, which errors a caller reads). An implementation must be safe for
// concurrent calls that do not share a path. The cleanup functions they
// return take no context on purpose: a cleanup must run even when the
// context of the operation has ended.
//
// Contexts: a method that works through files takes one and honours it
// between two of them (RepoFiles, WriteArchive, Extract, Install), failing
// with ctx.Err(). The ones that are a few system calls take none (Abs,
// Scratch, Target, Publish): there is nothing in the middle of them to
// stop at, and a publish that began finishes.

// Workspace gives backup and restore the places they work in: the absolute
// form of the paths their caller names, and private scratch directories for
// the files they stage on the way.
type Workspace interface {
	// Abs returns path made absolute against the working directory of the
	// process and cleaned, as filepath.Abs does. Its error (the working
	// directory cannot be read) is unwrapped.
	Abs(path string) (string, error)
	// Scratch creates a new directory, private to the user, named prefix
	// followed by random digits, and returns it with remove, which deletes
	// it and everything in it. With near, an absolute path, the directory is
	// made on the file system the work ends on: in near when that is a
	// directory, else in the nearest directory above near that exists, so
	// that what is staged there can be renamed to near's place and a large
	// file never lands in a temporary directory too small for it. With a
	// blank near it is made in the system's temporary directory. Its error
	// is the operating system's, unwrapped; nothing is created then.
	Scratch(near, prefix string) (dir string, remove func(), err error)
}

// absPath is the one way the package makes a path its caller names absolute:
// Workspace.Abs, with a failure worded after what the path is for ("output",
// "input", "target"). The repository path never comes this way: the driver
// resolved it before the service was built.
//
// Errors: the error of Workspace.Abs, wrapped.
//
// Time: O(n) | Space: O(n), where n is the length of the result.
func absPath(ws Workspace, what, path string) (string, error) {
	abs, err := ws.Abs(path)
	if err != nil {
		return "", fmt.Errorf("resolve %s path: %w", what, err)
	}
	return abs, nil
}

// BackupFiles is the file side of a backup: the repository files that travel
// beside the bundle, and the archive itself.
type BackupFiles interface {
	Workspace
	// RepoFiles returns an archive source for every file under the given
	// roots of the repository the file side is bound to, each holding the
	// bytes the file had during the call (ArchiveSource.Data): a root that
	// is a file is itself the source, a directory is walked in lexical
	// order, a root that does not exist is skipped. The roots are taken
	// one after the other, in the order given: the files of a root are
	// listed and then read, once and in that order, before the next root
	// is listed. So a later root is listed as it is once every earlier
	// root has been read, which is what lets the first root name files of
	// the others (see BackupService.stageSources). The copy holds at most
	// room bytes: a file that does not fit in what the files before it
	// left stays a source on disk (ArchiveSource.Path), read when the
	// archive is written. name turns the path of a file relative to the
	// repository, slash-separated, into its entry name, or refuses the
	// file. Links to regular files are read by content; a file that is not
	// a regular one, a refused name, an unreadable directory, a file that
	// cannot be read and one whose size changes while it is read fail the
	// call, with an error that names the file; ctx ends the call between
	// two files, with ctx.Err().
	RepoFiles(ctx context.Context, roots []string, name func(rel string) (string, error), room int64) ([]ArchiveSource, error)
	// WriteArchive writes at path a gzip-compressed tar holding the content
	// of every source, in order and under its name, then the entry trailer
	// returns; trailer receives the name, size and sha256 of every source as
	// it was archived, in the same order. Every entry is a regular file with
	// mode 0644 and modification time modTime. The archive appears at path
	// complete or not at all: it is written to a temporary file beside path,
	// flushed to stable storage and renamed over path, and any failure
	// deletes the temporary file and leaves what was at path untouched. A
	// source on disk that is not a regular file, or whose size changes while
	// it is archived, fails the call; ctx ends the copy of a source.
	WriteArchive(ctx context.Context, path string, sources []ArchiveSource, modTime time.Time, trailer func(files []BackupFile) (name string, data []byte, err error)) error
}

// RestoreFiles is the file side of a restore: the target it publishes to,
// the archive it stages, the copy of the staged repository files and the
// move of the finished repository to its target.
type RestoreFiles interface {
	Workspace
	// Target reports what is at path, where a restore is about to publish.
	// It writes nothing. Its errors already say which step failed.
	Target(path string) (TargetState, error)
	// Extract reads the archive at path to its end and does with every
	// entry, in archive order, what plan decides before any of its bytes is
	// read. kind is "" for a regular file whose bytes the archive stores,
	// as many as its header declares; otherwise it is, for messages, the
	// entry's type code in the archive, quoted, or the word sparse for a
	// regular file the archive stores only in part (the rest being holes
	// it declares), which a few hundred bytes of archive can declare to be
	// of any size. plan's error ends the extraction as it is. The result
	// lists every entry in archive order. An archive that cannot be read as
	// a gzip-compressed tar to its end, a kept entry above its limit and a
	// staged file that already exists are ErrInvalidBackup; ctx ends a
	// copy, and so the extraction at the entry it has reached.
	Extract(ctx context.Context, path string, plan func(name, kind string) (EntryPlan, error)) ([]ExtractedEntry, error)
	// Install copies every staged file, in order, to its Rel under dir,
	// creating the directories it needs; the error of a file names its Rel.
	// ctx ends the call between two files, with ctx.Err().
	Install(ctx context.Context, dir string, files []StagedFile) error
	// Publish moves the repository built at build, a directory directly
	// inside a directory Scratch made in target or beside it, to target,
	// and reports what stopped it. Where nothing is at target, the missing
	// directories above it are created and build is renamed to it: target
	// appears whole or not at all. Where target is the directory the
	// scratch directory was made in, an empty directory then, every entry
	// of build is moved into it, or none when one cannot be. A target that
	// came to hold something else meanwhile is left as it is, nothing is
	// moved and the state says what is there (TargetNotEmpty,
	// TargetNotDir); any other failure is an error that says which step
	// failed. With a nil error and neither of these states the repository
	// is at target.
	Publish(build, target string) (TargetState, error)
}

// ArchiveSource is one file to archive: the entry name it takes and where
// its bytes are, a file on disk, read when the archive is written, or, with
// an empty Path, Data, read before.
type ArchiveSource struct {
	Name string // slash-separated entry name
	Path string // file on disk; empty for a source held in memory
	Data []byte // the bytes of a source without a Path
}

// EntryPlan is what Extract does with the bytes of one entry: write them to
// a new file (Stage), keep them in memory (Keep), or, when both are zero,
// only hash them.
type EntryPlan struct {
	// Stage is the file the entry is written to. It must not exist yet; its
	// missing parent directories are created, private to the user. The
	// file gets the bytes the archive stores for the entry, as many as its
	// header declares, and nothing else bounds it: a bundle may have any
	// size. (An entry that would give more than the archive stores is no
	// regular file to plan: see Extract.)
	Stage string
	// Keep, when Stage is empty, keeps the entry in memory; an entry of more
	// than Keep bytes fails the extraction.
	Keep int64
}

// ExtractedEntry is what Extract read of one entry.
type ExtractedEntry struct {
	// BackupFile holds the entry's name and the size and sha256 of its
	// bytes; SHA256 is empty for a kept entry.
	BackupFile
	// Data holds the bytes of a kept entry, and is nil for any other.
	Data []byte
}

// StagedFile is a repository file of an archive, staged for Install.
type StagedFile struct {
	Rel  string // slash-separated path relative to the repository
	Path string // the staged copy
}

// TargetState is what Target and Publish find at the path a restore
// publishes to.
type TargetState int

// The states of a restore target. A restore publishes only to TargetAbsent
// and TargetEmpty, and refuses the others (refusal).
const (
	// TargetAbsent: nothing exists at the path.
	TargetAbsent TargetState = iota
	// TargetEmpty: an empty directory.
	TargetEmpty
	// TargetNotEmpty: a directory that holds at least one entry.
	TargetNotEmpty
	// TargetNotDir: something that is not a directory.
	TargetNotDir
)

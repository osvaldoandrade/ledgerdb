package dr

import (
	"context"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// The ports of the three services. The git adapter (internal/infra/gitrepo)
// implements the bundle, stream and truncate ports, internal/infra the
// codecs, the sidecar snapshot and the file side, internal/platform the
// clock, and a verify use case of internal/app/integrity, through
// IntegrityVerifierFunc, the verifier. An implementation must be safe for
// the concurrent use its caller makes of the service.
//
// The ports of BackupService and TruncateService are bound to the
// repository the service is bound to (the composition root builds both from
// the one path the driver resolved), so none of their methods takes a
// repository path. The ports of RestoreService take the path of the
// target: a restore creates the repository it writes, at a path each call
// decides, so nothing can be bound to it beforehand.

// Bundler writes the git side of a backup.
type Bundler interface {
	// Bundle writes at bundlePath, which does not exist yet, a git bundle of
	// every ref of the repository the bundler is bound to and every object
	// they reach.
	Bundle(ctx context.Context, bundlePath string) error
}

// BundleRestorer restores the git side of a backup into a fresh bare
// repository.
type BundleRestorer interface {
	// RestoreBundle initialises a bare repository at repoPath, the restore
	// target, which is absent or an empty directory, and pulls every ref
	// from bundlePath into it. It may leave a partial repository behind when
	// it fails: Restore then undoes the target.
	RestoreBundle(ctx context.Context, bundlePath, repoPath string) error
}

// RepoForgetter is implemented by restorers that keep process-wide state per
// repository path (cached git handles). Restore calls ForgetRepo after it
// deletes a repository it created, so a long-lived process (serve, SDK) never
// reuses a handle for a directory that no longer exists.
type RepoForgetter interface {
	// ForgetRepo drops what the restorer keeps for repoPath; it cannot fail.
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
	// Verify checks the repository at repoPath, the restore target, as
	// integrity.VerifyService does, and reports broken streams as issues,
	// not as an error.
	Verify(ctx context.Context, repoPath string, opts integrityapp.VerifyOptions) (integrityapp.VerifyResult, error)
}

// IntegrityVerifierFunc adapts a function to IntegrityVerifier. A verify
// use case is bound to one repository and a restore names its target only
// when it runs, so the composition root passes a function that builds, for
// the target it is given, a verify use case bound to it and runs it.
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

// TruncateStreamLister enumerates the document streams a truncate plans for.
type TruncateStreamLister interface {
	// ListDocStreams returns the path of every document stream on the main
	// branch of the repository the lister is bound to (e.g.
	// "documents/users/DOC_<hash>").
	ListDocStreams(ctx context.Context) ([]string, error)
}

// TruncateReadStore reads the transactions of a stream of the repository it
// is bound to.
type TruncateReadStore interface {
	// LoadStreamHead returns the content hash of the transaction the stream's
	// HEAD names, or "" when the stream has no HEAD.
	LoadStreamHead(ctx context.Context, streamPath string) (string, error)
	// LoadStreamTxs returns every transaction file of the stream.
	LoadStreamTxs(ctx context.Context, streamPath string) ([]doc.TxBlob, error)
}

// TruncateDecoder turns stored transaction bytes (TxV3) back into a
// transaction.
type TruncateDecoder interface {
	Decode(data []byte) (domain.Transaction, error)
}

// TruncateHasher returns the content hash that links a transaction to its
// parent (hex SHA-256).
type TruncateHasher interface {
	SumHex(data []byte) string
}

// TruncateExecutor records a truncate plan.
type TruncateExecutor interface {
	// Truncate records plan for the repository the executor is bound to and
	// says where. It must not remove data: it keeps a safety branch at the
	// current main and records the plan on a separate branch, leaving main
	// and its history untouched.
	Truncate(ctx context.Context, plan TruncatePlan, opts TruncateOptions) (TruncateExecution, error)
}

// The file side of backup and restore. These ports carry what the use cases
// want done with files, never how: internal/infra/backupfile implements them
// with tar, gzip, temporary files and renames, and the use cases keep every
// decision (what an archive holds, which entries are refused, where each one
// goes, which errors a caller reads). An implementation must be safe for
// concurrent calls that do not share a path. The cleanup functions they
// return take no context on purpose: a cleanup must run even when the
// context of the operation has ended.

// Workspace gives backup and restore the places they work in: the absolute
// form of the paths their caller names, and private scratch directories for
// the files they stage on the way.
type Workspace interface {
	// Abs returns path made absolute against the working directory of the
	// process and cleaned, as filepath.Abs does. Its error (the working
	// directory cannot be read) is unwrapped.
	Abs(path string) (string, error)
	// Scratch creates a new directory, private to the user, in the system's
	// temporary directory, named prefix followed by random digits, and
	// returns it with remove, which deletes it and everything in it. Its
	// error is the operating system's, unwrapped.
	Scratch(ctx context.Context, prefix string) (dir string, remove func(), err error)
}

// BackupFiles is the file side of a backup: the repository files that travel
// beside the bundle, and the archive itself.
type BackupFiles interface {
	Workspace
	// RepoFiles returns an archive source for every file under the given
	// roots of the repository the file side is bound to: a root that is a
	// file is itself the source, a directory is walked in lexical order, a
	// root that does not exist is skipped. name turns the path of a file
	// relative to the repository, slash-separated, into its entry name, or
	// refuses the file. Links to regular files are archived by content; a
	// file that is not a regular one, a refused name and an unreadable
	// directory fail the call, with an error that names the file.
	RepoFiles(ctx context.Context, roots []string, name func(rel string) (string, error)) ([]ArchiveSource, error)
	// WriteArchive writes at path a gzip-compressed tar holding the content
	// of every source, in order and under its name, then the entry trailer
	// returns; trailer receives the name, size and sha256 of every source as
	// it was archived, in the same order. Every entry is a regular file with
	// mode 0644 and modification time modTime. The archive appears at path
	// complete or not at all: it is written to a temporary file beside path,
	// flushed to stable storage and renamed over path, and any failure
	// deletes the temporary file and leaves what was at path untouched. A
	// source that is not a regular file, or whose size changes while it is
	// archived, fails the call; ctx ends the copy of a source.
	WriteArchive(ctx context.Context, path string, sources []ArchiveSource, modTime time.Time, trailer func(files []BackupFile) (name string, data []byte, err error)) error
}

// RestoreFiles is the file side of a restore: the target it writes to, the
// archive it stages, and the copy of the staged repository files.
type RestoreFiles interface {
	Workspace
	// Target reports what is at path, where a restore is about to write,
	// and returns undo, which deletes what the restore creates there: the
	// path itself when it was absent, the entries of the directory (not the
	// directory) when it was empty, and nothing for the states a restore
	// refuses. Its errors already say which step failed.
	Target(ctx context.Context, path string) (state TargetState, undo func(), err error)
	// Extract reads the archive at path to its end and does with every
	// entry, in archive order, what plan decides before any of its bytes is
	// read. kind is "" for a regular file and otherwise the entry's type
	// code in the archive, quoted, for messages; plan's error ends the
	// extraction as it is. The result lists every entry in archive order.
	// An archive that cannot be read as a gzip-compressed tar to its end, a
	// kept entry above its limit and a staged file that already exists are
	// ErrInvalidBackup; ctx ends a copy.
	Extract(ctx context.Context, path string, plan func(name, kind string) (EntryPlan, error)) ([]ExtractedEntry, error)
	// Install copies every staged file, in order, to its Rel under target,
	// creating the directories it needs; the error of a file names its Rel.
	Install(ctx context.Context, target string, files []StagedFile) error
}

// ArchiveSource is one file to archive: the entry name it takes and the file
// on disk that holds its bytes.
type ArchiveSource struct {
	Name string // slash-separated entry name
	Path string // file on disk
}

// EntryPlan is what Extract does with the bytes of one entry: write them to
// a new file (Stage), keep them in memory (Keep), or, when both are zero,
// only hash them.
type EntryPlan struct {
	// Stage is the file the entry is written to. It must not exist yet; its
	// missing parent directories are created, private to the user.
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

// TargetState is what Target finds at the path a restore writes to.
type TargetState int

// The states of a restore target. A restore writes only into TargetAbsent and
// TargetEmpty, and refuses the others.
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

// Package backupfile is the file system side of LedgerDB's backup and
// restore use cases (internal/app/dr). It writes a backup archive, one gzip
// stream holding one tar stream, to a temporary file that it fsyncs and
// renames into place; it reads an archive back and stages its entries in a
// directory of the use case's choosing; and it does the small file work
// around both: the absolute form of the paths a caller names, private scratch
// directories next to the place the work ends at, the copy of the files git
// does not track of the repository a Files value names (Files.RepoPath), the
// probe of the target of a restore, the copy of the restored files into the
// directory the repository is built in, and the move of that directory to
// the target.
//
// Files implements dr.BackupFiles and dr.RestoreFiles. The use cases keep
// every decision: what an archive holds and in which order, backup.json, the
// checks of every entry and where it is staged, the error texts of those
// decisions. This package keeps the mechanics, and the errors that describe
// them: which file or stream operation failed, and dr.ErrInvalidBackup for
// an archive that cannot be read as a gzip-compressed tar to its end.
//
// Invariants: the layout of an archive (regular-file entries with mode 0644
// and the backup's time, in the order the use case gives) is the backup
// format, which every release must keep reading; an archive appears at its
// path complete or not at all; a restore works in a scratch directory of its
// own and touches its target only to publish a finished repository there,
// and never deletes or replaces what was at the target before it began, nor
// what it finds there when it publishes. One window is left, which
// Files.Publish states: between its look at a target that is a directory
// and the renames into it, a file created there under a name of the
// repository is replaced. The characterization tests here and in
// internal/app/dr pin them.
//
// Flushes: the archive of a backup is flushed to the device before it takes
// its name, and its directory after (platform.SyncDir, best effort). What a
// restore writes is not flushed here: a restore that returns has renamed a
// whole repository into place, and a power loss soon after may still lose
// it, as it may lose a clone.
//
// Contexts: the methods that work through files honour theirs between two
// of them (RepoFiles, WriteArchive, Extract, Install); the ones that are a
// few system calls take none (Abs, Scratch, Target, Publish).
//
// Concurrency: Files holds nothing that changes, so one value may serve any
// number of backups and restores at once, as long as they do not share an
// output path, a staging directory or a restore target.
package backupfile

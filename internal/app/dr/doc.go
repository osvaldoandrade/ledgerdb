// Package dr hosts disaster-recovery use cases: backup, restore, and truncate.
//
// BackupService writes a sealed archive of a repository: a git bundle of
// every ref, the repository files git does not track (db.yaml, collections/,
// migrations/), an optional snapshot of the SQLite sidecar, and backup.json,
// which records the sha256 of every other entry. RestoreService checks such
// an archive and restores it into a new repository, or proves that it can be
// restored (VerifyBackup). TruncateService plans the truncation of old
// history and records the plan without removing anything.
//
// The package does no I/O itself. It decides what an archive holds and in
// which order, the layout versions and backup.json, the checks every entry
// must pass and where it is staged, which repository files may be restored,
// when a restore refuses its target or cleans it up, and the order of the
// steps. Git, the sidecar, the clock and the file system are reached through
// the ports of ports.go, which the composition roots fill with adapters of
// internal/infra: the archive and file mechanics are those of
// internal/infra/backupfile. The version a backup records is given to
// NewBackupService, not read from the build.
//
// Concurrency: a service holds only the ports and values it was built with
// and never changes them, so it is safe for concurrent use whenever its ports
// are, as long as two operations do not share an output path or a restore
// target.
package dr

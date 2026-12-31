// Package dr hosts disaster-recovery use cases: backup and restore.
//
// BackupService writes a sealed archive of a repository: a git bundle of
// every ref, the repository files git does not track (db.yaml, collections/,
// migrations/), an optional snapshot of the SQLite sidecar, and backup.json,
// which records the sha256 of every other entry. RestoreService checks such
// an archive and restores it into a new repository, or proves that it can be
// restored (VerifyBackup). The truncation of old history is a use case of
// its own (internal/app/truncate).
//
// Two invariants hold whatever happens meanwhile. An archive is one
// consistent repository, also of a repository that is written while it is
// backed up: its db.yaml never names a migration the rest of the archive
// lacks, because the repository files are copied before the bundle is
// taken, and db.yaml before the files it names are listed
// (BackupService.stageSources). A restore builds its repository in a private
// directory of its own on the file system of the target, and moves it to the
// target only once it is whole and verified: a target that did not exist
// appears by one rename or not at all, and what another process puts at the
// target meanwhile is neither restored into nor deleted
// (RestoreService.Restore).
//
// BackupService is bound to one repository, the path its constructor takes
// first, which the driver resolved; its ports are bound to it too, and a
// blank path is refused (domain.ErrRepoPathRequired) when the service runs.
// RestoreService is bound to none: a restore creates the repository it
// writes, for a target each call decides, and hands its ports that target
// and the directory it builds in.
//
// The package does no I/O itself. It decides what an archive holds and in
// which order, the layout versions and backup.json, the checks every entry
// must pass and where it is staged, which repository files may be restored,
// where a backup and a restore stage their work, when a restore refuses its
// target, and the order of the steps. Git, the sidecar, the integrity
// verifier, the clock and the file system are reached through the ports of
// ports.go, given to the constructors as named ports, which the composition
// roots fill with adapters of internal/infra: the archive and file mechanics
// are those of internal/infra/backupfile. The version a backup records is
// given to NewBackupService, not read from the build. Keeping every decision
// here is what lets an adapter change while the archives it writes stay the
// same byte for byte.
//
// Concurrency: a service holds only the path, ports and values it was built
// with and never changes them, so it is safe for concurrent use whenever its
// ports are, as long as two operations do not share an output path or a
// restore target. The package starts no goroutine: every unexported method
// runs on the goroutine of the operation that calls it, and every function
// that is not a method reads only its arguments and the package's read-only
// tables, so any goroutine may call it.
package dr

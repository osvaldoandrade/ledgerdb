package dr

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// BackupService writes a single gzip-compressed tar holding a git bundle of
// the repository it is bound to, the repository files git does not track
// (db.yaml, collections/, migrations/), an optional snapshot of the SQLite
// sidecar and a backup.json manifest that records the sha256 of every
// archived file. The repository may be written while it is backed up: the
// archive is still one consistent repository (see stageSources).
//
// Invariants: the bundler and the file side are bound to repoPath too; the
// composition root builds all three from the path the driver resolved.
// Concurrency: the fields are set by NewBackupService and never change, so
// Backup may run from several goroutines at once when the ports allow it, as
// long as the runs do not share an output path.
type BackupService struct {
	repoPath    string // the repository backed up; backup.json records it
	bundler     Bundler
	snapshotter SidecarSnapshotter // nil: sidecar backups fail
	files       BackupFiles
	clock       chain.Clock
	version     string // recorded in backup.json unless the options override it
}

// NewBackupService builds a BackupService bound to the repository at
// repoPath, over ports bound to the same repository. A blank repoPath is
// kept as it is and refused by Backup. ports.Snapshotter may be nil (see
// BackupPorts). version is what backup.json records as ledgerdb_version: the
// composition root passes the version of the running binary, so the use case
// does not read link-time build information itself.
func NewBackupService(repoPath string, ports BackupPorts, version string) *BackupService {
	return &BackupService{repoPath: repoPath, bundler: ports.Bundler, snapshotter: ports.Snapshotter, files: ports.Files, clock: ports.Clock, version: version}
}

// Backup writes the archive of the repository the service is bound to at
// opts.OutputPath (default ledgerdb-backup-<utc>.tar.gz in the working
// directory), in this order: the bundle, db.yaml and the files of
// collections/ and migrations/ as repo/<path> in walk order, the sidecar
// snapshot, and backup.json last, so that its file list describes exactly
// the bytes archived. The sidecar is snapshotted, the repository files are
// copied and the repository is bundled first (stageSources, which says why
// in that order), then the archive is written whole.
//
// Requires: with opts.IncludeSidecar, a sidecar path and a snapshotter.
// Guarantees: the archive is one consistent repository: db.yaml never names
// a migration the rest of the archive lacks (see stageSources). The clock is
// read once: backup.json and the result record that time in UTC, the default
// name carries it to the second and the tar entries to the nearest second.
// backup.json records the bound path as source_repo_path. The archive
// appears at the output path complete or not at all, and a previous archive
// there survives any failure. The bundle and the snapshot are staged in a
// private directory next to the output (the directory the archive goes to,
// or the nearest one above it that exists), which is removed in every case:
// they can be as large as the repository, and the system's temporary
// directory may be a small RAM disk. A backup that is killed leaves that
// directory, ledgerdb-backup-<digits>, behind.
// Errors: domain.ErrRepoPathRequired for a blank bound path,
// ErrSidecarPathRequired and an error for a sidecar asked of a service
// without a snapshotter (no composition root builds a backup without a
// snapshotter: the characterization tests pin this error), tested in this
// order before anything is touched; the error of BackupFiles.RepoFiles as
// it is; the bundler's error as it is; the errors of WriteArchive as they
// are, among them one wrapping ctx.Err() when ctx ends while a file is
// archived. Other errors name the failed step. Every error comes with a
// zero result.
// Concurrency: see BackupService.
// Why the staging directory falls back to the system's: a directory that
// cannot take it (read-only, or below a file) cannot take the archive
// either, and the backup then fails at the output path, with the error of
// that path; only a backup with no place to stage at all fails here.
//
// Time: O(R + B + f·log f) | Space: O(f + c), where R is the size of the
// repository the bundler reads, B the bytes archived (bundle, repository
// files, snapshot), f the number of archived files (backup.json lists them,
// and the walk that finds them sorts each directory) and c the size of the
// repository files, which are held in memory up to repoCopyLimit.
func (s *BackupService) Backup(ctx context.Context, opts BackupOptions) (BackupResult, error) {
	if err := domain.RequireRepoPath(s.repoPath); err != nil {
		return BackupResult{}, err
	}
	sidecarPath := strings.TrimSpace(opts.SidecarPath)
	if opts.IncludeSidecar {
		if sidecarPath == "" {
			return BackupResult{}, ErrSidecarPathRequired
		}
		if s.snapshotter == nil {
			return BackupResult{}, errors.New("sidecar snapshotter not configured")
		}
	}

	now := s.clock.Now().UTC()
	output := strings.TrimSpace(opts.OutputPath)
	if output == "" {
		output = fmt.Sprintf("ledgerdb-backup-%s.tar.gz", now.Format("20060102T150405Z"))
	}
	absOutput, err := absPath(s.files, "output", output)
	if err != nil {
		return BackupResult{}, err
	}

	stagingDir, removeStaging, err := s.files.Scratch(filepath.Dir(absOutput), "ledgerdb-backup-")
	if err != nil {
		stagingDir, removeStaging, err = s.files.Scratch("", "ledgerdb-backup-")
	}
	if err != nil {
		return BackupResult{}, fmt.Errorf("create staging dir: %w", err)
	}
	defer removeStaging()

	sources, err := s.stageSources(ctx, stagingDir, opts.IncludeSidecar, sidecarPath)
	if err != nil {
		return BackupResult{}, err
	}

	version := strings.TrimSpace(opts.LedgerDBVersion)
	if version == "" {
		version = s.version
	}
	manifest := BackupManifest{
		FormatVersion:   BackupFormatVersion,
		CreatedAt:       now,
		SourceRepoPath:  s.repoPath,
		LedgerDBVersion: version,
		IncludesSidecar: opts.IncludeSidecar,
	}
	if err := s.files.WriteArchive(ctx, absOutput, sources, now, manifest.seal); err != nil {
		return BackupResult{}, err
	}

	return BackupResult{
		OutputPath:      absOutput,
		BundleSize:      manifest.BundleSize,
		BundleHash:      manifest.BundleHash,
		CreatedAt:       manifest.CreatedAt,
		IncludesSidecar: manifest.IncludesSidecar,
		FormatVersion:   manifest.FormatVersion,
		Files:           len(manifest.Files),
		LedgerDBVersion: manifest.LedgerDBVersion,
	}, nil
}

// stageSources produces everything the archive will contain, in archive
// order: the bundle, the repository files, the sidecar snapshot, all of the
// repository the ports are bound to. It takes them in the order that keeps
// the three usable together, since the repository may be written meanwhile:
// the sidecar snapshot, then the copy of the repository files, then the
// bundle.
//
// Invariant: the archive never records more than it holds. The repository
// files are read once, in one pass and before the bundle, db.yaml first and
// whole before collections/ and migrations/ are so much as listed
// (BackupFiles.RepoFiles takes its roots one after the other; up to
// repoCopyLimit bytes in all, which no configuration reaches); a migration
// writes the files of its collection first and its name into db.yaml last,
// and main only moves forward. So every migration the archived db.yaml
// names as applied was whole on disk when the other roots were listed: it
// has the files of its collection, as it left them or newer, and its
// migration file in the archive, and the bundle holds every transaction
// that was committed when db.yaml was read: db.yaml never names a migration
// the bundle lacks. A migration applied while the backup runs may be in the
// archive without its name in db.yaml, as after a `migrate apply` that was
// interrupted: on the restored repository it is pending and is applied
// again. The reverse, a name in db.yaml without its files, would make
// `migrate apply` skip the migration for good, and cannot happen. The
// sidecar comes first for the same reason: every commit the snapshot has
// indexed is then also in the bundle. Main only moves forward
// in the append mode, which the two statements about the bundle assume: in
// the amend mode every write is a new root commit that keeps only the
// latest transaction of each document, so the bundle holds the state of
// every document as it was when db.yaml was read, or a newer one, and may
// lack the commit the snapshot indexed last.
//
// Requires: stagingDir is private to this backup; with includeSidecar, a
// snapshotter and a non-blank sidecarPath.
// Errors: the snapshotter's error, wrapped; the error of
// BackupFiles.RepoFiles as it is, ctx.Err() among them when ctx ends while
// the files are copied; the bundler's error as it is.
// Why the files are copied and not only listed: read while the archive is
// written, minutes after a large bundle, db.yaml could name a migration
// applied meanwhile whose files the earlier listing did not have.
//
// Time: O(R + S + c + f·log f) | Space: O(f + min(c, repoCopyLimit)), where
// R is the size of the repository, S that of the sidecar, f the number of
// repository files (the walk that finds them sorts each directory) and c
// their total size.
func (s *BackupService) stageSources(ctx context.Context, stagingDir string, includeSidecar bool, sidecarPath string) ([]ArchiveSource, error) {
	var sidecar *ArchiveSource
	if includeSidecar {
		snapshotPath := filepath.Join(stagingDir, "sidecar.db")
		if err := s.snapshotter.SnapshotTo(ctx, sidecarPath, snapshotPath); err != nil {
			return nil, fmt.Errorf("snapshot sidecar: %w", err)
		}
		sidecar = &ArchiveSource{Name: sidecarEntryName(sidecarPath), Path: snapshotPath}
	}

	repoFiles, err := s.files.RepoFiles(ctx, repoArchiveRoots[:], repoEntryName, repoCopyLimit)
	if err != nil {
		return nil, err
	}
	bundlePath := filepath.Join(stagingDir, BackupBundleName)
	if err := s.bundler.Bundle(ctx, bundlePath); err != nil {
		return nil, err
	}
	sources := append([]ArchiveSource{{Name: BackupBundleName, Path: bundlePath}}, repoFiles...)
	if sidecar != nil {
		sources = append(sources, *sidecar)
	}
	return sources, nil
}

// seal completes m with what the archive holds, files being every entry
// before backup.json as it was archived, and returns backup.json, its last
// entry: two-space indented JSON without a trailing newline.
//
// Guarantees: m.Files is files; m.BundleHash and m.BundleSize describe the
// entry repo.bundle.
// Errors: the JSON encoder's error, wrapped.
// Concurrency: it fills m, which only the Backup call that built it holds;
// WriteArchive calls it once.
//
// Time: O(f) | Space: O(f), where f is the number of files.
func (m *BackupManifest) seal(files []BackupFile) (string, []byte, error) {
	m.Files = files
	for _, file := range files {
		if file.Name == BackupBundleName {
			m.BundleHash, m.BundleSize = file.SHA256, file.Size
		}
	}
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return "", nil, fmt.Errorf("encode backup manifest: %w", err)
	}
	return BackupManifestName, data, nil
}

package dr

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// BackupService writes a single gzip-compressed tar holding a git bundle of
// the repository it is bound to, the repository files git does not track
// (db.yaml, collections/, migrations/), an optional snapshot of the SQLite
// sidecar and a backup.json manifest that records the sha256 of every
// archived file.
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
	clock       Clock
	version     string // recorded in backup.json unless the options override it
}

// NewBackupService builds a BackupService bound to the repository at
// repoPath, over ports bound to the same repository. A blank repoPath is
// kept as it is and refused by Backup. ports.Snapshotter may be nil when
// sidecar backups are not needed; requesting one then fails. version is what
// backup.json records as ledgerdb_version: the composition root passes the
// version of the running binary, so the use case does not read link-time
// build information itself.
func NewBackupService(repoPath string, ports BackupPorts, version string) *BackupService {
	return &BackupService{repoPath: repoPath, bundler: ports.Bundler, snapshotter: ports.Snapshotter, files: ports.Files, clock: ports.Clock, version: version}
}

// Backup writes the archive of the repository the service is bound to at
// opts.OutputPath (default ledgerdb-backup-<utc>.tar.gz in the working
// directory), in this order: the bundle, db.yaml and the files of
// collections/ and migrations/ as repo/<path> in walk order, the sidecar
// snapshot, and backup.json last, so that its file list describes exactly
// the bytes archived. The sidecar is snapshotted and the repository bundled
// into a private staging directory first, then the archive is written whole.
//
// Requires: with opts.IncludeSidecar, a sidecar path and a snapshotter.
// Guarantees: the clock is read once: backup.json and the result record that
// time in UTC, the default name carries it to the second and the tar entries
// to the nearest second. backup.json records the bound path as
// source_repo_path. The archive appears at the output path complete or not
// at all, and a previous archive there survives any failure; the staging
// directory is removed in every case.
// Errors: domain.ErrRepoPathRequired for a blank bound path,
// ErrSidecarPathRequired and "sidecar snapshotter not configured" (no
// composition root builds a backup without a snapshotter: the
// characterization tests pin this error), tested in this order before
// anything is touched; "resolve output path: <cause>";
// "create staging dir: <cause>"; "snapshot sidecar: <cause>"; the bundler's
// error as it is; the errors of BackupFiles.RepoFiles and WriteArchive as
// they are, among them one wrapping ctx.Err() when ctx ends while a file is
// archived. Every error comes with a zero result.
// Concurrency: see BackupService.
//
// Time: O(R + B) | Space: O(f), where R is the size of the repository the
// bundler reads, B the bytes archived (bundle, repository files, snapshot)
// and f the number of archived files (backup.json lists them).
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
	absOutput, err := s.files.Abs(output)
	if err != nil {
		return BackupResult{}, fmt.Errorf("resolve output path: %w", err)
	}

	stagingDir, removeStaging, err := s.files.Scratch(ctx, "ledgerdb-backup-")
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
// repository the ports are bound to. The sidecar is snapshotted before the
// repository is bundled: main only moves forward, so every commit the
// snapshot has indexed is then also in the bundle and the pair stays usable
// together.
//
// Requires: stagingDir is private to this backup; with includeSidecar, a
// snapshotter and a non-blank sidecarPath.
// Errors: "snapshot sidecar: <cause>"; the bundler's error as it is; the
// error of BackupFiles.RepoFiles as it is.
//
// Time: O(R + S + f) | Space: O(f), where R is the size of the repository,
// S that of the sidecar and f the number of repository files.
func (s *BackupService) stageSources(ctx context.Context, stagingDir string, includeSidecar bool, sidecarPath string) ([]ArchiveSource, error) {
	var sidecar *ArchiveSource
	if includeSidecar {
		snapshotPath := filepath.Join(stagingDir, "sidecar.db")
		if err := s.snapshotter.SnapshotTo(ctx, sidecarPath, snapshotPath); err != nil {
			return nil, fmt.Errorf("snapshot sidecar: %w", err)
		}
		sidecar = &ArchiveSource{Name: sidecarEntryName(sidecarPath), Path: snapshotPath}
	}

	bundlePath := filepath.Join(stagingDir, BackupBundleName)
	if err := s.bundler.Bundle(ctx, bundlePath); err != nil {
		return nil, err
	}
	repoFiles, err := s.files.RepoFiles(ctx, repoArchiveRoots, repoEntryName)
	if err != nil {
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
// Errors: "encode backup manifest: <cause>".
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

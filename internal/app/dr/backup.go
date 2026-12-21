package dr

import (
	"archive/tar"
	"bufio"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/paths"
	"github.com/osvaldoandrade/ledgerdb/internal/buildinfo"
)

// archiveFile is where a backup archive is written before it is renamed into
// place. *os.File satisfies it; tests inject write, sync and close failures.
type archiveFile interface {
	io.Writer
	Name() string
	Sync() error
	Close() error
}

// archiveSource is one file to archive under Name.
type archiveSource struct {
	Name string // slash-separated archive name
	Path string // file on disk
}

// BackupService writes a single gzip-compressed tar holding a git bundle of
// the repository, the repository files git does not track (db.yaml,
// collections/, migrations/), an optional snapshot of the SQLite sidecar and a
// backup.json manifest that records the sha256 of every archived file.
type BackupService struct {
	bundler     Bundler
	snapshotter SidecarSnapshotter
	clock       Clock
	createTemp  func(dir, pattern string) (archiveFile, error)
}

// NewBackupService constructs a BackupService. snapshotter may be nil when
// sidecar backups are not needed; requesting one then fails.
func NewBackupService(bundler Bundler, snapshotter SidecarSnapshotter, clock Clock) *BackupService {
	return &BackupService{
		bundler:     bundler,
		snapshotter: snapshotter,
		clock:       clock,
		createTemp: func(dir, pattern string) (archiveFile, error) {
			return os.CreateTemp(dir, pattern)
		},
	}
}

// Backup writes the archive at opts.OutputPath (default
// ledgerdb-backup-<utc>.tar.gz). The archive is assembled in a temporary file
// next to the destination, fsynced and renamed into place only once complete,
// so a failure never leaves a partial archive at the output path and never
// clobbers a previous backup stored there.
func (s *BackupService) Backup(ctx context.Context, repoPath string, opts BackupOptions) (BackupResult, error) {
	absRepoPath, err := paths.NormalizeRepoPath(repoPath)
	if err != nil {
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
	absOutput, err := resolveBackupOutput(opts.OutputPath, now)
	if err != nil {
		return BackupResult{}, err
	}

	stagingDir, err := os.MkdirTemp("", "ledgerdb-backup-")
	if err != nil {
		return BackupResult{}, fmt.Errorf("create staging dir: %w", err)
	}
	defer func() {
		_ = os.RemoveAll(stagingDir)
	}()

	sources, err := s.stageSources(ctx, absRepoPath, stagingDir, opts.IncludeSidecar, sidecarPath)
	if err != nil {
		return BackupResult{}, err
	}

	version := strings.TrimSpace(opts.LedgerDBVersion)
	if version == "" {
		version = buildinfo.ResolvedVersion()
	}
	manifest := BackupManifest{
		FormatVersion:   BackupFormatVersion,
		CreatedAt:       now,
		SourceRepoPath:  absRepoPath,
		LedgerDBVersion: version,
		IncludesSidecar: opts.IncludeSidecar,
	}
	if err := s.writeArchiveAtomically(ctx, absOutput, sources, &manifest); err != nil {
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

func resolveBackupOutput(output string, now time.Time) (string, error) {
	output = strings.TrimSpace(output)
	if output == "" {
		output = defaultBackupName(now)
	}
	absOutput, err := filepath.Abs(output)
	if err != nil {
		return "", fmt.Errorf("resolve output path: %w", err)
	}
	return absOutput, nil
}

func defaultBackupName(now time.Time) string {
	return fmt.Sprintf("ledgerdb-backup-%s.tar.gz", now.UTC().Format("20060102T150405Z"))
}

// stageSources produces everything the archive will contain, in archive
// order. The sidecar is snapshotted before the repository is bundled: main
// only moves forward, so every commit the snapshot has indexed is then also in
// the bundle and the pair stays usable together.
func (s *BackupService) stageSources(ctx context.Context, repoPath, stagingDir string, includeSidecar bool, sidecarPath string) ([]archiveSource, error) {
	var sidecar *archiveSource
	if includeSidecar {
		snapshotPath := filepath.Join(stagingDir, "sidecar.db")
		if err := s.snapshotter.SnapshotTo(ctx, sidecarPath, snapshotPath); err != nil {
			return nil, fmt.Errorf("snapshot sidecar: %w", err)
		}
		sidecar = &archiveSource{Name: sidecarEntryName(sidecarPath), Path: snapshotPath}
	}

	bundlePath := filepath.Join(stagingDir, BackupBundleName)
	if err := s.bundler.Bundle(ctx, repoPath, bundlePath); err != nil {
		return nil, err
	}
	sources := []archiveSource{{Name: BackupBundleName, Path: bundlePath}}

	repoFiles, err := collectRepoFiles(repoPath)
	if err != nil {
		return nil, err
	}
	sources = append(sources, repoFiles...)
	if sidecar != nil {
		sources = append(sources, *sidecar)
	}
	return sources, nil
}

// collectRepoFiles lists db.yaml and every file under collections/ and
// migrations/ as repo/<relative path>. Symlinks to regular files are archived
// by content; any other non-regular file fails the backup instead of being
// silently left out.
func collectRepoFiles(repoPath string) ([]archiveSource, error) {
	var sources []archiveSource
	for _, root := range repoArchiveRoots {
		rootPath := filepath.Join(repoPath, root)
		if _, err := os.Lstat(rootPath); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, fmt.Errorf("stat %s: %w", rootPath, err)
		}
		err := filepath.WalkDir(rootPath, func(filePath string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if entry.IsDir() {
				return nil
			}
			source, err := repoFileSource(repoPath, filePath)
			if err != nil {
				return err
			}
			sources = append(sources, source)
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("collect %s: %w", root, err)
		}
	}
	return sources, nil
}

func repoFileSource(repoPath, filePath string) (archiveSource, error) {
	info, err := os.Stat(filePath)
	if err != nil {
		return archiveSource{}, fmt.Errorf("stat %s: %w", filePath, err)
	}
	if !info.Mode().IsRegular() {
		return archiveSource{}, fmt.Errorf("cannot archive %s: not a regular file", filePath)
	}
	rel, err := filepath.Rel(repoPath, filePath)
	if err != nil {
		return archiveSource{}, fmt.Errorf("relative path of %s: %w", filePath, err)
	}
	name := path.Join(BackupRepoDir, filepath.ToSlash(rel))
	if err := checkEntryName(name); err != nil {
		return archiveSource{}, fmt.Errorf("cannot archive %s: %w", filePath, err)
	}
	return archiveSource{Name: name, Path: filePath}, nil
}

// writeArchiveAtomically writes the archive to a unique temporary file in the
// destination directory, fsyncs it, closes it and only then renames it over
// outputPath. Any failure removes the temporary file.
func (s *BackupService) writeArchiveAtomically(ctx context.Context, outputPath string, sources []archiveSource, manifest *BackupManifest) (err error) {
	dir := filepath.Dir(outputPath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create output directory: %w", err)
	}
	tmp, err := s.createTemp(dir, filepath.Base(outputPath)+".*.tmp")
	if err != nil {
		return fmt.Errorf("create backup temp file: %w", err)
	}
	tmpPath := tmp.Name()
	closed := false
	defer func() {
		if err == nil {
			return
		}
		if !closed {
			_ = tmp.Close()
		}
		_ = os.Remove(tmpPath)
	}()

	if err = writeArchive(ctx, tmp, sources, manifest); err != nil {
		return err
	}
	// Without the fsync a crash after the rename could expose a complete
	// looking archive whose data never reached the disk.
	if err = tmp.Sync(); err != nil {
		return fmt.Errorf("sync backup archive: %w", err)
	}
	closed = true
	if err = tmp.Close(); err != nil {
		return fmt.Errorf("close backup archive: %w", err)
	}
	if err = os.Rename(tmpPath, outputPath); err != nil {
		return fmt.Errorf("move backup archive into place: %w", err)
	}
	syncDir(dir)
	return nil
}

// archiveWriteBuffer batches the small writes compress/flate emits (a few
// hundred bytes each for compressible data) into large file writes.
const archiveWriteBuffer = 1 << 20

// writeArchive streams sources into a gzip-compressed tar on w and appends
// backup.json last, so its file list describes exactly the bytes archived and
// no file is read twice. The tar writer, the gzip writer and the buffer are
// closed or flushed in that order and their errors returned: they write the
// final blocks and the gzip footer, and ignoring a failure there used to
// report a truncated archive as a successful backup.
func writeArchive(ctx context.Context, w io.Writer, sources []archiveSource, manifest *BackupManifest) error {
	buffered := bufio.NewWriterSize(w, archiveWriteBuffer)
	gz := gzip.NewWriter(buffered)
	tw := tar.NewWriter(gz)

	manifest.Files = make([]BackupFile, 0, len(sources))
	for _, source := range sources {
		file, err := addFileEntry(ctx, tw, source, manifest.CreatedAt)
		if err != nil {
			return err
		}
		manifest.Files = append(manifest.Files, file)
		if source.Name == BackupBundleName {
			manifest.BundleHash = file.SHA256
			manifest.BundleSize = file.Size
		}
	}

	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return fmt.Errorf("encode backup manifest: %w", err)
	}
	if err := addBytesEntry(tw, BackupManifestName, data, manifest.CreatedAt); err != nil {
		return err
	}
	if err := tw.Close(); err != nil {
		return fmt.Errorf("finish tar stream: %w", err)
	}
	if err := gz.Close(); err != nil {
		return fmt.Errorf("finish gzip stream: %w", err)
	}
	if err := buffered.Flush(); err != nil {
		return fmt.Errorf("write backup archive: %w", err)
	}
	return nil
}

func addFileEntry(ctx context.Context, tw *tar.Writer, source archiveSource, modTime time.Time) (BackupFile, error) {
	f, err := os.Open(source.Path)
	if err != nil {
		return BackupFile{}, fmt.Errorf("open %s: %w", source.Path, err)
	}
	defer func() {
		_ = f.Close()
	}()
	info, err := f.Stat()
	if err != nil {
		return BackupFile{}, fmt.Errorf("stat %s: %w", source.Path, err)
	}
	if !info.Mode().IsRegular() {
		return BackupFile{}, fmt.Errorf("cannot archive %s: not a regular file", source.Path)
	}
	return copyEntry(ctx, tw, source.Name, f, info.Size(), modTime)
}

// copyEntry streams exactly size bytes from r into the archive as name and
// hashes them on the way. The header has already promised size bytes, so a
// source that ends early or keeps growing was modified while being archived
// and the backup fails rather than recording a torn copy.
func copyEntry(ctx context.Context, tw *tar.Writer, name string, r io.Reader, size int64, modTime time.Time) (BackupFile, error) {
	header := &tar.Header{
		Typeflag: tar.TypeReg,
		Name:     name,
		Mode:     0o644,
		Size:     size,
		ModTime:  modTime,
	}
	if err := tw.WriteHeader(header); err != nil {
		return BackupFile{}, fmt.Errorf("write tar header %s: %w", name, err)
	}
	hasher := sha256.New()
	written, err := io.Copy(io.MultiWriter(tw, hasher), &contextReader{ctx: ctx, r: io.LimitReader(r, size)})
	if err != nil {
		return BackupFile{}, fmt.Errorf("archive %s: %w", name, err)
	}
	if written != size {
		return BackupFile{}, fmt.Errorf("archive %s: source shrank while being archived (%d of %d bytes)", name, written, size)
	}
	var probe [1]byte
	if n, _ := r.Read(probe[:]); n > 0 {
		return BackupFile{}, fmt.Errorf("archive %s: source grew while being archived", name)
	}
	return BackupFile{Name: name, Size: size, SHA256: hex.EncodeToString(hasher.Sum(nil))}, nil
}

func addBytesEntry(tw *tar.Writer, name string, data []byte, modTime time.Time) error {
	header := &tar.Header{
		Typeflag: tar.TypeReg,
		Name:     name,
		Mode:     0o644,
		Size:     int64(len(data)),
		ModTime:  modTime,
	}
	if err := tw.WriteHeader(header); err != nil {
		return fmt.Errorf("write tar header %s: %w", name, err)
	}
	if _, err := tw.Write(data); err != nil {
		return fmt.Errorf("write tar body %s: %w", name, err)
	}
	return nil
}

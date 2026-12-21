package dr

import (
	"archive/tar"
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
	"path/filepath"
	"sort"
	"strings"

	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
)

// maxManifestBytes bounds backup.json; it lists file names and hashes, so even
// very large repositories stay far below it.
const maxManifestBytes = 16 << 20

// RestoreService reverses BackupService: it validates the archive, restores
// the bundle into a fresh bare repository, writes back db.yaml, collections/
// and migrations/, and runs a deep integrity verify. The SQLite sidecar is
// never restored; it is rebuilt from the repository with `index sync`.
type RestoreService struct {
	restorer BundleRestorer
	verifier IntegrityVerifier
	clock    Clock
}

// NewRestoreService constructs a RestoreService.
func NewRestoreService(restorer BundleRestorer, verifier IntegrityVerifier, clock Clock) *RestoreService {
	return &RestoreService{restorer: restorer, verifier: verifier, clock: clock}
}

// Restore performs the restore. It accepts format v1 and v2 archives. Nothing
// is written to the target before every hash the archive records has been
// checked, and when a later step fails (bundle import, file restore,
// integrity verify) everything the restore created at the target is removed.
func (s *RestoreService) Restore(ctx context.Context, opts RestoreOptions) (RestoreResult, error) {
	absInput, err := resolveRestoreInput(opts.InputPath)
	if err != nil {
		return RestoreResult{}, err
	}
	target := strings.TrimSpace(opts.TargetPath)
	if target == "" {
		target = fmt.Sprintf("restored-%s", s.clock.Now().UTC().Format("20060102T150405Z"))
	}
	absTarget, err := filepath.Abs(target)
	if err != nil {
		return RestoreResult{}, fmt.Errorf("resolve target path: %w", err)
	}
	targetExisted, err := checkRestoreTarget(absTarget)
	if err != nil {
		return RestoreResult{}, err
	}

	stagingDir, err := os.MkdirTemp("", "ledgerdb-restore-")
	if err != nil {
		return RestoreResult{}, fmt.Errorf("create staging dir: %w", err)
	}
	defer func() {
		_ = os.RemoveAll(stagingDir)
	}()

	archive, err := extractArchive(ctx, absInput, stagingDir)
	if err != nil {
		return RestoreResult{}, err
	}

	result := RestoreResult{
		TargetPath:            absTarget,
		BundleHash:            archive.bundleHash,
		FormatVersion:         archive.manifest.FormatVersion,
		VerifiedFiles:         archive.verifiedFiles,
		SidecarInBackup:       archive.sidecar,
		BackupCreatedAt:       archive.manifest.CreatedAt,
		BackupLedgerDBVersion: archive.manifest.LedgerDBVersion,
	}

	committed := false
	defer func() {
		if !committed {
			s.discardTarget(absTarget, targetExisted)
		}
	}()

	if err := s.restorer.RestoreBundle(ctx, archive.bundlePath, absTarget); err != nil {
		return RestoreResult{}, err
	}
	restored, err := installRepoFiles(absTarget, archive.repoFiles)
	if err != nil {
		return RestoreResult{}, err
	}
	result.RestoredFiles = restored

	if opts.SkipVerify {
		result.IntegritySkipped = true
		committed = true
		return result, nil
	}

	verify, err := s.verifier.Verify(ctx, absTarget, integrityapp.VerifyOptions{Deep: true})
	if err != nil {
		return RestoreResult{}, fmt.Errorf("verify restored repo: %w", err)
	}
	result.Streams = verify.Streams
	result.IntegrityValid = verify.Valid
	result.Issues = verify.Issues
	if len(verify.Issues) > 0 {
		return result, fmt.Errorf("%w: %d issue(s) in %d stream(s)",
			ErrIntegrityFailed, len(verify.Issues), verify.Streams)
	}

	committed = true
	return result, nil
}

// VerifyBackup proves that the archive at inputPath can be restored: it
// checks every recorded hash, restores into a temporary directory, runs a
// deep integrity verify there and removes the copy. When the restored
// repository fails verification the report (with its issues) is returned
// together with an error wrapping ErrIntegrityFailed.
func (s *RestoreService) VerifyBackup(ctx context.Context, inputPath string) (BackupVerifyResult, error) {
	absInput, err := resolveRestoreInput(inputPath)
	if err != nil {
		return BackupVerifyResult{}, err
	}
	tmpDir, err := os.MkdirTemp("", "ledgerdb-backup-verify-")
	if err != nil {
		return BackupVerifyResult{}, fmt.Errorf("create verify dir: %w", err)
	}
	target := filepath.Join(tmpDir, "repo")
	defer func() {
		_ = os.RemoveAll(tmpDir)
		s.forgetRepo(target)
	}()

	restored, err := s.Restore(ctx, RestoreOptions{InputPath: absInput, TargetPath: target})
	report := BackupVerifyResult{
		InputPath:       absInput,
		FormatVersion:   restored.FormatVersion,
		CreatedAt:       restored.BackupCreatedAt,
		LedgerDBVersion: restored.BackupLedgerDBVersion,
		BundleHash:      restored.BundleHash,
		VerifiedFiles:   restored.VerifiedFiles,
		RestoredFiles:   len(restored.RestoredFiles),
		IncludesSidecar: restored.SidecarInBackup,
		Streams:         restored.Streams,
		IntegrityValid:  restored.IntegrityValid,
		Issues:          restored.Issues,
	}
	if err != nil {
		if errors.Is(err, ErrIntegrityFailed) {
			return report, err
		}
		return BackupVerifyResult{}, err
	}
	report.Valid = true
	return report, nil
}

func resolveRestoreInput(input string) (string, error) {
	input = strings.TrimSpace(input)
	if input == "" {
		return "", fmt.Errorf("%w: input path required", ErrInvalidBackup)
	}
	absInput, err := filepath.Abs(input)
	if err != nil {
		return "", fmt.Errorf("resolve input path: %w", err)
	}
	return absInput, nil
}

// checkRestoreTarget refuses targets that already hold data. It reports
// whether the (empty) directory existed, so a failed restore removes only what
// it created itself.
func checkRestoreTarget(target string) (bool, error) {
	info, err := os.Stat(target)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("stat target: %w", err)
	}
	if !info.IsDir() {
		return false, fmt.Errorf("target %s exists and is not a directory", target)
	}
	entries, err := os.ReadDir(target)
	if err != nil {
		return false, fmt.Errorf("read target dir: %w", err)
	}
	if len(entries) != 0 {
		return false, fmt.Errorf("target %s is not empty", target)
	}
	return true, nil
}

// discardTarget removes a failed restore. The target was verified to be empty
// or absent before anything was written, so everything in it is ours.
func (s *RestoreService) discardTarget(target string, existed bool) {
	if existed {
		if entries, err := os.ReadDir(target); err == nil {
			for _, entry := range entries {
				_ = os.RemoveAll(filepath.Join(target, entry.Name()))
			}
		}
	} else {
		_ = os.RemoveAll(target)
	}
	s.forgetRepo(target)
}

func (s *RestoreService) forgetRepo(target string) {
	if forgetter, ok := s.restorer.(RepoForgetter); ok {
		forgetter.ForgetRepo(target)
	}
}

// stagedRepoFile is a repository file extracted into the staging directory.
type stagedRepoFile struct {
	rel    string // slash-separated, relative to the repository directory
	path   string // staged copy
	legacy bool   // top-level db.yaml of a v1 archive
}

// extractedArchive is a fully validated archive staged on disk.
type extractedArchive struct {
	manifest      BackupManifest
	bundlePath    string
	bundleHash    string
	repoFiles     []stagedRepoFile
	sidecar       bool
	verifiedFiles int
}

// extractArchive stages every entry of the archive under stagingDir while
// hashing it, then validates the result against backup.json. backup.json is
// the first entry of v1 archives and the last of v2 archives, so validation
// can only happen once the whole archive has been read.
func extractArchive(ctx context.Context, archivePath, stagingDir string) (extractedArchive, error) {
	f, err := os.Open(archivePath)
	if err != nil {
		return extractedArchive{}, fmt.Errorf("open backup: %w", err)
	}
	defer func() {
		_ = f.Close()
	}()

	gz, err := gzip.NewReader(f)
	if err != nil {
		return extractedArchive{}, invalidf("not a gzip stream: %v", err)
	}
	defer func() {
		_ = gz.Close()
	}()

	x := &archiveExtractor{
		ctx:        ctx,
		stagingDir: stagingDir,
		seen:       make(map[string]struct{}),
		entries:    make(map[string]BackupFile),
	}
	tr := tar.NewReader(gz)
	for {
		header, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return extractedArchive{}, invalidf("read tar: %v", err)
		}
		if err := x.extract(header, tr); err != nil {
			return extractedArchive{}, err
		}
	}
	// Reading to the end of the gzip stream verifies its CRC and length
	// footer, which also covers entries no hash protects (v1 db.yaml).
	if _, err := io.Copy(io.Discard, &contextReader{ctx: ctx, r: gz}); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return extractedArchive{}, ctxErr
		}
		return extractedArchive{}, invalidf("corrupt gzip stream: %v", err)
	}
	return x.finish()
}

type archiveExtractor struct {
	ctx          context.Context
	stagingDir   string
	seen         map[string]struct{}
	entries      map[string]BackupFile // every entry except backup.json
	order        []string
	manifestData []byte
	manifestSeen bool
	bundlePath   string
	repoFiles    []stagedRepoFile
	sidecar      bool
}

func (x *archiveExtractor) extract(header *tar.Header, r io.Reader) error {
	name := header.Name
	if err := checkEntryName(name); err != nil {
		return invalidf("%v", err)
	}
	if _, dup := x.seen[name]; dup {
		return invalidf("duplicate entry %q", name)
	}
	x.seen[name] = struct{}{}
	// Links, devices and directories are never written by backup; links in
	// particular could point the extraction outside the staging directory.
	if header.Typeflag != tar.TypeReg {
		return invalidf("entry %q is not a regular file (type %q)", name, header.Typeflag)
	}

	if name == BackupManifestName {
		return x.readManifest(r)
	}

	var (
		file BackupFile
		err  error
	)
	switch {
	case name == BackupBundleName:
		dst := filepath.Join(x.stagingDir, BackupBundleName)
		file, err = x.stage(name, r, dst)
		x.bundlePath = dst
	case name == BackupRepoManifestName: // v1 layout
		dst := filepath.Join(x.stagingDir, "legacy", BackupRepoManifestName)
		file, err = x.stage(name, r, dst)
		x.repoFiles = append(x.repoFiles, stagedRepoFile{rel: BackupRepoManifestName, path: dst, legacy: true})
	case strings.HasPrefix(name, BackupRepoDir+"/"):
		rel := strings.TrimPrefix(name, BackupRepoDir+"/")
		if !isRestorableRepoFile(rel) {
			return invalidf("entry %q is not a restorable repository file", name)
		}
		local, locErr := filepath.Localize(rel)
		if locErr != nil {
			return invalidf("entry %q: %v", name, locErr)
		}
		dst := filepath.Join(x.stagingDir, BackupRepoDir, local)
		file, err = x.stage(name, r, dst)
		x.repoFiles = append(x.repoFiles, stagedRepoFile{rel: rel, path: dst})
	case strings.HasPrefix(name, SidecarDirName+"/"):
		// The sidecar is rebuildable and never restored, but it is still
		// hashed so a damaged sidecar in a v2 archive is reported.
		file, err = x.hashCopy(name, io.Discard, r)
		x.sidecar = true
	default:
		// v1 readers skipped entries they did not know; v2 archives must
		// list every entry, which finish enforces.
		file, err = x.hashCopy(name, io.Discard, r)
	}
	if err != nil {
		return err
	}
	x.entries[name] = file
	x.order = append(x.order, name)
	return nil
}

func (x *archiveExtractor) readManifest(r io.Reader) error {
	data, err := io.ReadAll(io.LimitReader(&contextReader{ctx: x.ctx, r: r}, maxManifestBytes+1))
	if err != nil {
		if ctxErr := x.ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return invalidf("read %s: %v", BackupManifestName, err)
	}
	if len(data) > maxManifestBytes {
		return invalidf("%s is larger than %d bytes", BackupManifestName, maxManifestBytes)
	}
	x.manifestData = data
	x.manifestSeen = true
	return nil
}

// stage writes one entry into the staging directory. O_EXCL makes two names
// that map to the same file (case-insensitive filesystems) fail loudly
// instead of one silently replacing the other.
func (x *archiveExtractor) stage(name string, r io.Reader, dst string) (BackupFile, error) {
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		return BackupFile{}, fmt.Errorf("create staging dir for %s: %w", name, err)
	}
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		if errors.Is(err, fs.ErrExist) {
			return BackupFile{}, invalidf("entry %q collides with another entry", name)
		}
		return BackupFile{}, fmt.Errorf("stage %s: %w", name, err)
	}
	file, copyErr := x.hashCopy(name, out, r)
	closeErr := out.Close()
	if copyErr != nil {
		return BackupFile{}, copyErr
	}
	if closeErr != nil {
		return BackupFile{}, fmt.Errorf("stage %s: %w", name, closeErr)
	}
	return file, nil
}

// hashCopy copies r to w and hashes the bytes. Read failures mean the archive
// itself is damaged (ErrInvalidBackup); write failures are local I/O errors.
func (x *archiveExtractor) hashCopy(name string, w io.Writer, r io.Reader) (BackupFile, error) {
	src := &readErrRecorder{r: &contextReader{ctx: x.ctx, r: r}}
	hasher := sha256.New()
	n, err := io.Copy(io.MultiWriter(w, hasher), src)
	if err != nil {
		if ctxErr := x.ctx.Err(); ctxErr != nil {
			return BackupFile{}, ctxErr
		}
		if src.err != nil {
			return BackupFile{}, invalidf("read %s: %v", name, err)
		}
		return BackupFile{}, fmt.Errorf("extract %s: %w", name, err)
	}
	return BackupFile{Name: name, Size: n, SHA256: hex.EncodeToString(hasher.Sum(nil))}, nil
}

func (x *archiveExtractor) finish() (extractedArchive, error) {
	if !x.manifestSeen {
		return extractedArchive{}, invalidf("missing %s", BackupManifestName)
	}
	var manifest BackupManifest
	if err := json.Unmarshal(x.manifestData, &manifest); err != nil {
		return extractedArchive{}, invalidf("parse %s: %v", BackupManifestName, err)
	}
	if x.bundlePath == "" {
		return extractedArchive{}, invalidf("missing %s", BackupBundleName)
	}

	out := extractedArchive{
		manifest:   manifest,
		bundlePath: x.bundlePath,
		bundleHash: x.entries[BackupBundleName].SHA256,
		sidecar:    x.sidecar,
	}
	switch manifest.FormatVersion {
	case 0:
		return extractedArchive{}, invalidf("format_version missing")
	case BackupFormatV1:
		if err := x.checkV1(manifest); err != nil {
			return extractedArchive{}, err
		}
		out.verifiedFiles = 1
	case BackupFormatVersion:
		if err := x.checkV2(manifest); err != nil {
			return extractedArchive{}, err
		}
		out.verifiedFiles = len(manifest.Files)
	default:
		return extractedArchive{}, invalidf("unsupported format_version %d (this ledgerdb reads %d to %d)",
			manifest.FormatVersion, BackupFormatV1, BackupFormatVersion)
	}

	// v1 archives carry db.yaml at the top level; v2 archives carry the
	// repository files under repo/. Only the layout matching the format is
	// restored.
	legacy := manifest.FormatVersion == BackupFormatV1
	for _, file := range x.repoFiles {
		if file.legacy == legacy {
			out.repoFiles = append(out.repoFiles, file)
		}
	}
	sort.Slice(out.repoFiles, func(i, j int) bool { return out.repoFiles[i].rel < out.repoFiles[j].rel })
	return out, nil
}

// checkV1 validates the only hash a v1 archive records: the bundle's.
func (x *archiveExtractor) checkV1(manifest BackupManifest) error {
	bundle := x.entries[BackupBundleName]
	if !strings.EqualFold(bundle.SHA256, manifest.BundleHash) {
		return invalidf("bundle hash mismatch (expected %s got %s)", manifest.BundleHash, bundle.SHA256)
	}
	if manifest.BundleSize != 0 && manifest.BundleSize != bundle.Size {
		return invalidf("bundle size mismatch (expected %d got %d)", manifest.BundleSize, bundle.Size)
	}
	return nil
}

// checkV2 requires the archive to hold exactly the files backup.json lists,
// with matching sizes and hashes.
func (x *archiveExtractor) checkV2(manifest BackupManifest) error {
	if len(manifest.Files) == 0 {
		return invalidf("%s lists no files", BackupManifestName)
	}
	listed := make(map[string]struct{}, len(manifest.Files))
	for _, want := range manifest.Files {
		if _, dup := listed[want.Name]; dup {
			return invalidf("%s lists %q twice", BackupManifestName, want.Name)
		}
		listed[want.Name] = struct{}{}
		got, ok := x.entries[want.Name]
		if !ok {
			return invalidf("%q is listed in %s but missing from the archive", want.Name, BackupManifestName)
		}
		if got.Size != want.Size {
			return invalidf("%s: size mismatch (manifest %d, archive %d)", want.Name, want.Size, got.Size)
		}
		if !strings.EqualFold(got.SHA256, want.SHA256) {
			return invalidf("%s: sha256 mismatch (manifest %s, archive %s)", want.Name, want.SHA256, got.SHA256)
		}
	}
	for _, name := range x.order {
		if _, ok := listed[name]; !ok {
			return invalidf("entry %q is not listed in %s", name, BackupManifestName)
		}
	}
	if manifest.BundleHash != "" && !strings.EqualFold(manifest.BundleHash, x.entries[BackupBundleName].SHA256) {
		return invalidf("bundle_hash does not match the archived bundle")
	}
	return nil
}

// installRepoFiles copies the staged repository files into the restored
// repository. Copy rather than rename: staging may be on another filesystem.
// The archive's copy wins over anything repository initialisation may have
// written (db.yaml); duplicate or colliding names were rejected while staging,
// and only db.yaml, collections/ and migrations/ can get here.
func installRepoFiles(target string, files []stagedRepoFile) ([]string, error) {
	restored := make([]string, 0, len(files))
	for _, file := range files {
		local, err := filepath.Localize(file.rel)
		if err != nil {
			return nil, invalidf("entry %q: %v", file.rel, err)
		}
		dst := filepath.Join(target, local)
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return nil, fmt.Errorf("restore %s: %w", file.rel, err)
		}
		if err := writeRestoredFile(file.path, dst); err != nil {
			return nil, fmt.Errorf("restore %s: %w", file.rel, err)
		}
		restored = append(restored, file.rel)
	}
	return restored, nil
}

func writeRestoredFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() {
		_ = in.Close()
	}()
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}

// readErrRecorder remembers a read failure so hashCopy can tell a damaged
// archive apart from a failing destination.
type readErrRecorder struct {
	r   io.Reader
	err error
}

func (r *readErrRecorder) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		r.err = err
	}
	return n, err
}

func invalidf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidBackup, fmt.Sprintf(format, args...))
}

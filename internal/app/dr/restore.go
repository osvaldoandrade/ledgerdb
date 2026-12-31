package dr

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
)

// maxManifestBytes bounds backup.json; it lists file names and hashes, so even
// very large repositories stay far below it.
const maxManifestBytes = 16 << 20

// archiveFormat is what restore does differently for one format version of
// the archive.
type archiveFormat struct {
	// check vouches for the entries with backup.json and returns how many of
	// them a recorded hash covers; files maps the name of every entry but
	// backup.json to what was read, and order lists those names in archive
	// order.
	check func(manifest BackupManifest, files map[string]BackupFile, order []string) (int, error)
	// legacy restores the repository files of the v1 layout, the top-level
	// db.yaml, instead of those under repo/.
	legacy bool
}

// archiveFormats are the format versions restore reads, indexed by version:
// every one from BackupFormatV1 to BackupFormatVersion (index 0 is never a
// version). A new layout bumps BackupFormatVersion and adds its row.
// Read-only.
var archiveFormats = [BackupFormatVersion + 1]archiveFormat{
	1: {check: checkV1, legacy: true},
	2: {check: checkV2},
}

// buildDirName names, inside the scratch directory of a restore, the
// directory the repository is built in. It is none of the names extraction
// stages entries at (repo.bundle, repo, legacy).
const buildDirName = "restored"

// RestoreService reverses BackupService: it validates the archive, restores
// the bundle into a fresh bare repository, writes back db.yaml, collections/
// and migrations/, runs a deep integrity verify and only then moves the
// repository to its target. The SQLite sidecar is never restored; it is
// rebuilt from the repository with `index sync`.
//
// Concurrency: the fields are set by NewRestoreService and never change, so
// Restore and VerifyBackup may run from several goroutines at once when the
// ports allow it, as long as two restores do not share a target.
type RestoreService struct {
	restorer BundleRestorer
	verifier IntegrityVerifier
	files    RestoreFiles
	clock    chain.Clock
}

// NewRestoreService builds a RestoreService over its ports. Unlike
// BackupService it is bound to no repository: every call decides its target
// and hands the directory it builds in to the restorer and the verifier.
func NewRestoreService(ports RestorePorts) *RestoreService {
	return &RestoreService{restorer: ports.Restorer, verifier: ports.Verifier, files: ports.Files, clock: ports.Clock}
}

// Restore restores the archive at opts.InputPath into opts.TargetPath
// (default restored-<utc> in the working directory). It accepts format v1 and
// v2 archives, in four steps: validate (the input path and the target),
// extract (the whole archive is staged and every hash it records checked),
// rebuild (the bundle is restored, the repository files are installed and,
// unless opts.SkipVerify, a deep integrity verify runs on the result) and
// publish (the repository moves to the target).
//
// Requires: a target that does not exist or is an empty directory; any other
// is refused before anything is staged.
// Guarantees: before the last step the restore writes only in a private
// directory of its own on the file system of the target,
// ledgerdb-restore-<digits>, where the archive is staged and the repository
// built: beside a target that does not exist (in the nearest directory above
// it that does), inside one that is an empty directory, which may be a mount
// point. That directory is removed in every case, after the restorer forgot
// the repository built in it; a restore that is killed leaves it behind. A
// target that does not exist appears whole, by one rename, or not at all; an
// empty directory receives every entry of the repository or none. What
// appears at the target while the restore runs is never taken for the target
// nor deleted: the restore then fails as it does for a target that was taken
// before. The restorer forgets the target too, whatever it cached for that
// path.
// Errors: ErrInvalidBackup when the input path is blank or the archive fails
// a check, before the repository is built; the errors of openTarget; the
// errors of RestoreFiles as they are; the restorer's error as it is;
// ErrIntegrityFailed when the verify reports issues, with the result (and its
// issues) beside the error; the errors of publish. Other errors name the
// failed step. Every error but ErrIntegrityFailed comes with a zero result,
// and the result beside ErrIntegrityFailed names no TargetPath: the
// repository that failed the verify was not published, so there is no
// restored repository at the target to name.
// Concurrency: see RestoreService.
// Why not in the system's temporary directory: the staged bundle and the
// repository are as large as the data, and only a directory on the target's
// file system can be renamed into place.
//
// Time: O(A + e·log e + V) | Space: O(e + k), plus the verify's, where A is
// the uncompressed size of the archive, V the cost of the integrity verify,
// e the number of entries and k the size of backup.json. A target that is
// refused costs openTarget alone.
func (s *RestoreService) Restore(ctx context.Context, opts RestoreOptions) (RestoreResult, error) {
	absInput, err := s.resolveInput(opts.InputPath)
	if err != nil {
		return RestoreResult{}, err
	}
	absTarget, near, err := s.openTarget(opts.TargetPath)
	if err != nil {
		return RestoreResult{}, err
	}
	work, removeWork, err := s.files.Scratch(near, "ledgerdb-restore-")
	if err != nil {
		return RestoreResult{}, fmt.Errorf("create staging dir: %w", err)
	}
	build := filepath.Join(work, buildDirName)
	// Whatever happens, a panic included: the handles first, the files
	// after, and the target's handle last, once the target holds what it
	// will hold.
	defer func() {
		s.restorer.ForgetRepo(build)
		removeWork()
		s.restorer.ForgetRepo(absTarget)
	}()

	result, err := s.rebuild(ctx, absInput, work, build, opts.SkipVerify)
	if err != nil {
		// Zero, but beside ErrIntegrityFailed, where it lists the issues.
		return result, err
	}
	if err := s.publish(build, absTarget); err != nil {
		return RestoreResult{}, err
	}
	result.TargetPath = absTarget
	return result, nil
}

// VerifyBackup proves that the archive at inputPath can be restored: it
// checks every recorded hash, rebuilds the repository in a temporary
// directory, runs a deep integrity verify there and removes the copy. It is
// a restore without a target: nothing is published.
//
// Guarantees: the temporary directory, ledgerdb-backup-verify-<digits> in
// the system's temporary directory, is removed, after the restorer forgot
// the repository built in it, whatever happens.
// Errors: ErrInvalidBackup for a blank input path or an archive that fails
// a check; those of rebuild; its own name the failed step. When the rebuilt
// repository fails verification the report (with its issues) is returned
// together with an error wrapping ErrIntegrityFailed; any other error comes
// with a zero report.
// Concurrency: see RestoreService.
// Why the system's temporary directory, where neither a restore nor a
// backup stages by choice: a verify has neither a target nor an output to
// work next to, and the directory of the archive may be one it cannot or
// should not write (backup media).
//
// Time: O(A + e·log e + V) | Space: O(e + k), plus the verify's, as for
// Restore: A is the uncompressed size of the archive, V the cost of the
// integrity verify, e the number of entries and k the size of backup.json.
func (s *RestoreService) VerifyBackup(ctx context.Context, inputPath string) (BackupVerifyResult, error) {
	absInput, err := s.resolveInput(inputPath)
	if err != nil {
		return BackupVerifyResult{}, err
	}
	work, removeWork, err := s.files.Scratch("", "ledgerdb-backup-verify-")
	if err != nil {
		return BackupVerifyResult{}, fmt.Errorf("create verify dir: %w", err)
	}
	build := filepath.Join(work, buildDirName)
	// The handles first, the files after.
	defer func() {
		s.restorer.ForgetRepo(build)
		removeWork()
	}()

	restored, err := s.rebuild(ctx, absInput, work, build, false)
	if err != nil && !errors.Is(err, ErrIntegrityFailed) {
		return BackupVerifyResult{}, err
	}
	return BackupVerifyResult{
		InputPath:       absInput,
		Valid:           err == nil,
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
	}, err
}

// resolveInput returns the absolute path of the archive a caller names.
//
// Errors: ErrInvalidBackup for a blank path; otherwise that of absPath.
//
// Time: O(n) | Space: O(n), where n is the length of input.
func (s *RestoreService) resolveInput(input string) (string, error) {
	input = strings.TrimSpace(input)
	if input == "" {
		return "", fmt.Errorf("%w: input path required", ErrInvalidBackup)
	}
	return absPath(s.files, "input", input)
}

// openTarget resolves the directory a restore publishes to, target or, when
// it is blank, restored-<UTC time to the second> in the working directory,
// and returns its absolute path with near, the place the restore works next
// to: the target itself when it is an empty directory, so that the scratch
// directory is made inside it, else the directory the target will be an
// entry of, so that it is made beside it.
//
// Guarantees: the target is absent or an empty directory; nothing is written
// to it.
// Errors: that of absPath; the error of RestoreFiles.Target as it is; those
// of refusal. None wraps a sentinel of this package.
//
// Time: O(n + d·log d) | Space: O(n + d), where n is the length of the path
// and d the number of entries of a directory already there (Target lists
// them, sorted).
func (s *RestoreService) openTarget(target string) (absTarget, near string, err error) {
	target = strings.TrimSpace(target)
	if target == "" {
		target = "restored-" + s.clock.Now().UTC().Format("20060102T150405Z")
	}
	if absTarget, err = absPath(s.files, "target", target); err != nil {
		return "", "", err
	}
	state, err := s.files.Target(absTarget)
	if err == nil {
		err = refusal(state, absTarget)
	}
	if err != nil {
		return "", "", err
	}
	if state == TargetEmpty {
		return absTarget, absTarget, nil
	}
	return absTarget, filepath.Dir(absTarget), nil
}

// refusal returns the error of a target in a state a restore does not
// publish to, and nil for the two it does (absent, an empty directory).
// Restore asks it twice: before anything is staged, and when the repository
// is published, for a target that was taken meanwhile.
//
// Errors: one for each of the two refused states, naming the target.
// Neither wraps a sentinel.
//
// Time: O(n) | Space: O(n), where n is the length of target.
func refusal(state TargetState, target string) error {
	switch state {
	case TargetNotDir:
		return fmt.Errorf("target %s exists and is not a directory", target)
	case TargetNotEmpty:
		return fmt.Errorf("target %s is not empty", target)
	}
	return nil
}

// rebuild stages the archive at absInput in work, checks it, builds the
// repository it holds at build, a directory of work that does not exist yet,
// and, unless skipVerify, runs a deep integrity verify on it: every step of
// a restore that needs no target. Restore publishes what it leaves at build;
// VerifyBackup only reads the result.
//
// Requires: work is private to this call, and its caller forgets build and
// removes work whatever rebuild returns.
// Guarantees: the result reports the archive and the repository, with no
// TargetPath. It is zero with every error but ErrIntegrityFailed.
// Errors: those of extract; the restorer's error as it is; the error of
// RestoreFiles.Install as it is; those of verify.
//
// Time: O(A + e·log e + V) | Space: O(e + k), plus the verify's, with A, V,
// e and k as in Restore.
func (s *RestoreService) rebuild(ctx context.Context, absInput, work, build string, skipVerify bool) (RestoreResult, error) {
	archive, err := s.extract(ctx, absInput, work)
	if err != nil {
		return RestoreResult{}, err
	}
	if err := s.restorer.RestoreBundle(ctx, archive.bundlePath, build); err != nil {
		return RestoreResult{}, err
	}
	if err := s.files.Install(ctx, build, archive.repoFiles); err != nil {
		return RestoreResult{}, err
	}
	result := RestoreResult{
		BundleHash:            archive.bundleHash,
		FormatVersion:         archive.manifest.FormatVersion,
		VerifiedFiles:         archive.verifiedFiles,
		RestoredFiles:         make([]string, 0, len(archive.repoFiles)),
		SidecarInBackup:       archive.sidecar,
		BackupCreatedAt:       archive.manifest.CreatedAt,
		BackupLedgerDBVersion: archive.manifest.LedgerDBVersion,
	}
	for _, file := range archive.repoFiles {
		result.RestoredFiles = append(result.RestoredFiles, file.Rel)
	}
	if skipVerify {
		result.IntegritySkipped = true
		return result, nil
	}
	return s.verify(ctx, build, result)
}

// verify runs the deep integrity verify on the repository built at build and
// returns result completed with its figures.
//
// Errors: the verifier's error, wrapped, with a zero result;
// ErrIntegrityFailed, followed by the counts of issues and streams, when
// the verify reports issues, with the result that lists them.
//
// Time: O(V) | Space: O(i), where V is the cost of the verify and i the
// number of issues.
func (s *RestoreService) verify(ctx context.Context, build string, result RestoreResult) (RestoreResult, error) {
	verify, err := s.verifier.Verify(ctx, build, integrityapp.VerifyOptions{Deep: true})
	if err != nil {
		return RestoreResult{}, fmt.Errorf("verify restored repo: %w", err)
	}
	result.Streams, result.IntegrityValid, result.Issues = verify.Streams, verify.Valid, verify.Issues
	if len(verify.Issues) > 0 {
		return result, fmt.Errorf("%w: %d issue(s) in %d stream(s)",
			ErrIntegrityFailed, len(verify.Issues), verify.Streams)
	}
	return result, nil
}

// publish moves the repository built at build to target, the last step of a
// restore and the only one that writes there.
//
// Requires: nothing reads build any more. The restorer forgets it first: its
// cached handle keeps pack files open, which on Windows blocks the move, and
// names a path that is about to be gone.
// Guarantees: see RestoreFiles.Publish: the target holds the whole
// repository, or what it held.
// Errors: the error of RestoreFiles.Publish as it is; those of refusal for a
// target that came to hold something while the restore ran.
//
// Time: O(d·log d) | Space: O(d), where d is the number of entries of the
// repository directory, which Publish lists in name order (one rename when
// the target does not exist).
func (s *RestoreService) publish(build, target string) error {
	s.restorer.ForgetRepo(build)
	state, err := s.files.Publish(build, target)
	if err != nil {
		return err
	}
	return refusal(state, target)
}

// stagedRepoFile is a repository file of the archive, staged for Install.
type stagedRepoFile struct {
	StagedFile
	legacy bool // the top-level db.yaml of a v1 archive
}

// extractedArchive is a fully validated archive staged on disk.
type extractedArchive struct {
	manifest      BackupManifest
	bundlePath    string       // the staged repo.bundle
	bundleHash    string       // its sha256, as read
	repoFiles     []StagedFile // to install, sorted by Rel
	sidecar       bool         // the archive holds an entry under sidecar/
	verifiedFiles int          // entries a recorded hash covers
}

// extract stages every entry of the archive at archivePath under stagingDir
// while hashing it, then validates the result against backup.json. backup.json
// is the first entry of v1 archives and the last of v2 archives, so validation
// can only happen once the whole archive has been read.
//
// Errors: those of RestoreFiles.Extract, and ErrInvalidBackup for an entry or
// a manifest that fails a check (see plan and finish).
//
// Time: O(A + e·log e) | Space: O(e + k), where A is the uncompressed size of
// the archive, e the number of entries and k the size of backup.json.
func (s *RestoreService) extract(ctx context.Context, archivePath, stagingDir string) (extractedArchive, error) {
	x := &extraction{stagingDir: stagingDir, seen: make(map[string]struct{})}
	entries, err := s.files.Extract(ctx, archivePath, x.plan)
	if err != nil {
		return extractedArchive{}, err
	}
	return x.finish(entries)
}

// extraction holds what plan has decided about the entries of one archive so
// far. It is used by one extract call, from one goroutine.
type extraction struct {
	stagingDir string
	seen       map[string]struct{} // every entry name met, backup.json included
	bundlePath string              // staged repo.bundle, once met
	repoFiles  []stagedRepoFile    // staged repository files, in archive order
	sidecar    bool                // an entry under sidecar/ was met
}

// plan decides what happens to the entry name, of the given kind ("" for a
// regular file), before any of its bytes is read, and records where it goes:
// backup.json is kept in memory, repo.bundle and the repository files (the
// v1 db.yaml, and repo/<path> for the files isRestorableRepoFile accepts)
// are staged, and everything else, the sidecar included, is only hashed: v1
// readers skipped entries they did not know, and v2 archives must list every
// entry, which finish enforces. The kinds of entry stay a switch: each one
// is handled by different steps, not by different data.
//
// Errors: ErrInvalidBackup, wrapped with the reason, for the first check
// that fails, in this order: an unsafe name (checkEntryName), a name seen
// before, an entry that is not a regular file whose bytes the archive
// stores (links in particular could point the extraction outside the
// staging directory, and a sparse entry declares bytes the archive does not
// hold, without bound: what is staged would no longer be bounded by what
// the archive stores), and a repo/ entry that is not a restorable
// repository file or not a local path here.
//
// Time: O(n) | Space: O(n), where n is the length of name.
func (x *extraction) plan(name, kind string) (EntryPlan, error) {
	if err := checkEntryName(name); err != nil {
		return EntryPlan{}, InvalidBackupf("%w", err)
	}
	if _, dup := x.seen[name]; dup {
		return EntryPlan{}, InvalidBackupf("duplicate entry %q", name)
	}
	x.seen[name] = struct{}{}
	if kind != "" {
		return EntryPlan{}, InvalidBackupf("entry %q is not a regular file (type %s)", name, kind)
	}

	switch {
	case name == BackupManifestName:
		return EntryPlan{Keep: maxManifestBytes}, nil
	case name == BackupBundleName:
		x.bundlePath = filepath.Join(x.stagingDir, BackupBundleName)
		return EntryPlan{Stage: x.bundlePath}, nil
	case name == BackupRepoManifestName: // v1 layout
		return x.stageRepoFile(BackupRepoManifestName, filepath.Join(x.stagingDir, "legacy", BackupRepoManifestName), true), nil
	case strings.HasPrefix(name, BackupRepoDir+"/"):
		rel := strings.TrimPrefix(name, BackupRepoDir+"/")
		if !isRestorableRepoFile(rel) {
			return EntryPlan{}, InvalidBackupf("entry %q is not a restorable repository file", name)
		}
		local, err := filepath.Localize(rel)
		if err != nil {
			return EntryPlan{}, InvalidBackupf("entry %q: %w", name, err)
		}
		return x.stageRepoFile(rel, filepath.Join(x.stagingDir, BackupRepoDir, local), false), nil
	case strings.HasPrefix(name, SidecarDirName+"/"):
		// The sidecar is rebuildable and never restored, but it is still
		// hashed so a damaged sidecar in a v2 archive is reported.
		x.sidecar = true
	}
	return EntryPlan{}, nil
}

// stageRepoFile records the repository file rel, staged at path, and returns
// the plan that stages it there.
func (x *extraction) stageRepoFile(rel, path string, legacy bool) EntryPlan {
	x.repoFiles = append(x.repoFiles, stagedRepoFile{StagedFile: StagedFile{Rel: rel, Path: path}, legacy: legacy})
	return EntryPlan{Stage: path}
}

// finish validates the extracted entries against backup.json and returns the
// archive to restore: its manifest, the staged bundle, and the repository
// files of the layout of its format version, sorted by path. v1 archives
// carry db.yaml at the top level; v2 archives carry the repository files
// under repo/; only the layout matching the format is restored.
//
// Errors: ErrInvalidBackup, wrapped with the reason, for a missing or
// unparsable backup.json, a missing bundle, a missing or unsupported format
// version (tested in this order), and a failed check of its archiveFormat.
//
// Time: O(e·log e + k) | Space: O(e + k), where e is the number of entries
// and k the size of backup.json.
func (x *extraction) finish(entries []ExtractedEntry) (extractedArchive, error) {
	var manifestData []byte
	manifestSeen := false
	files := make(map[string]BackupFile, len(entries)) // every entry but backup.json
	order := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.Name == BackupManifestName {
			manifestData, manifestSeen = entry.Data, true
			continue
		}
		files[entry.Name] = entry.BackupFile
		order = append(order, entry.Name)
	}

	if !manifestSeen {
		return extractedArchive{}, InvalidBackupf("missing %s", BackupManifestName)
	}
	var manifest BackupManifest
	if err := json.Unmarshal(manifestData, &manifest); err != nil {
		return extractedArchive{}, InvalidBackupf("parse %s: %w", BackupManifestName, err)
	}
	if x.bundlePath == "" {
		return extractedArchive{}, InvalidBackupf("missing %s", BackupBundleName)
	}
	version := manifest.FormatVersion
	if version == 0 {
		return extractedArchive{}, InvalidBackupf("format_version missing")
	}
	if version < BackupFormatV1 || version > BackupFormatVersion {
		return extractedArchive{}, InvalidBackupf("unsupported format_version %d (this ledgerdb reads %d to %d)",
			version, BackupFormatV1, BackupFormatVersion)
	}
	format := archiveFormats[version]
	verified, err := format.check(manifest, files, order)
	if err != nil {
		return extractedArchive{}, err
	}

	out := extractedArchive{
		manifest:      manifest,
		bundlePath:    x.bundlePath,
		bundleHash:    files[BackupBundleName].SHA256,
		sidecar:       x.sidecar,
		verifiedFiles: verified,
	}
	for _, file := range x.repoFiles {
		if file.legacy == format.legacy {
			out.repoFiles = append(out.repoFiles, file.StagedFile)
		}
	}
	sort.Slice(out.repoFiles, func(i, j int) bool { return out.repoFiles[i].Rel < out.repoFiles[j].Rel })
	return out, nil
}

// checkV1 validates the only hash a v1 archive records, the bundle's, and
// returns 1, the number of entries it covers; order is unused.
//
// Errors: ErrInvalidBackup for a bundle whose sha256, or recorded non-zero
// size, differs from what the archive holds.
func checkV1(manifest BackupManifest, files map[string]BackupFile, _ []string) (int, error) {
	bundle := files[BackupBundleName]
	if !strings.EqualFold(bundle.SHA256, manifest.BundleHash) {
		return 0, InvalidBackupf("bundle hash mismatch (expected %s got %s)", manifest.BundleHash, bundle.SHA256)
	}
	if manifest.BundleSize != 0 && manifest.BundleSize != bundle.Size {
		return 0, InvalidBackupf("bundle size mismatch (expected %d got %d)", manifest.BundleSize, bundle.Size)
	}
	return 1, nil
}

// checkV2 requires the archive to hold exactly the files backup.json lists,
// with matching sizes and hashes, and returns their number; files maps the
// name of every entry but backup.json to what was read, and order lists
// those names in archive order.
//
// Errors: ErrInvalidBackup, wrapped with the first difference found: an
// empty list, a name listed twice, a listed file missing, a size or a sha256
// that differs (in the order of the list), an entry not listed (in archive
// order), a bundle_hash that is not the bundle's.
//
// Time: O(f + e) | Space: O(f), where f is the number of listed files and e
// the number of entries.
func checkV2(manifest BackupManifest, files map[string]BackupFile, order []string) (int, error) {
	if len(manifest.Files) == 0 {
		return 0, InvalidBackupf("%s lists no files", BackupManifestName)
	}
	listed := make(map[string]struct{}, len(manifest.Files))
	for _, want := range manifest.Files {
		if _, dup := listed[want.Name]; dup {
			return 0, InvalidBackupf("%s lists %q twice", BackupManifestName, want.Name)
		}
		listed[want.Name] = struct{}{}
		got, ok := files[want.Name]
		if !ok {
			return 0, InvalidBackupf("%q is listed in %s but missing from the archive", want.Name, BackupManifestName)
		}
		if got.Size != want.Size {
			return 0, InvalidBackupf("%s: size mismatch (manifest %d, archive %d)", want.Name, want.Size, got.Size)
		}
		if !strings.EqualFold(got.SHA256, want.SHA256) {
			return 0, InvalidBackupf("%s: sha256 mismatch (manifest %s, archive %s)", want.Name, want.SHA256, got.SHA256)
		}
	}
	for _, name := range order {
		if _, ok := listed[name]; !ok {
			return 0, InvalidBackupf("entry %q is not listed in %s", name, BackupManifestName)
		}
	}
	if manifest.BundleHash != "" && !strings.EqualFold(manifest.BundleHash, files[BackupBundleName].SHA256) {
		return 0, InvalidBackupf("bundle_hash does not match the archived bundle")
	}
	return len(manifest.Files), nil
}

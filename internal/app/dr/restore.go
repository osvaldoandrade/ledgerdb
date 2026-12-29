package dr

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strings"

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

// RestoreService reverses BackupService: it validates the archive, restores
// the bundle into a fresh bare repository, writes back db.yaml, collections/
// and migrations/, and runs a deep integrity verify. The SQLite sidecar is
// never restored; it is rebuilt from the repository with `index sync`.
//
// Concurrency: the fields are set by NewRestoreService and never change, so
// Restore and VerifyBackup may run from several goroutines at once when the
// ports allow it, as long as two restores do not share a target.
type RestoreService struct {
	restorer BundleRestorer
	verifier IntegrityVerifier
	files    RestoreFiles
	clock    Clock
}

// NewRestoreService builds a RestoreService over its ports. restorer may
// also implement RepoForgetter. Unlike the other services of the package it
// is bound to no repository: every call decides its target and hands it to
// restorer and verifier.
func NewRestoreService(restorer BundleRestorer, verifier IntegrityVerifier, files RestoreFiles, clock Clock) *RestoreService {
	return &RestoreService{restorer: restorer, verifier: verifier, files: files, clock: clock}
}

// Restore restores the archive at opts.InputPath into opts.TargetPath
// (default restored-<utc> in the working directory). It accepts format v1 and
// v2 archives: the whole archive is staged and every hash it records checked
// before anything is written to the target; then the bundle is restored, the
// repository files are installed and, unless opts.SkipVerify, a deep
// integrity verify runs on the result.
//
// Requires: a target that does not exist or is an empty directory; any other
// is refused before anything is staged.
// Guarantees: when a step after the checks fails (bundle import, file
// install, integrity verify), everything the restore created at the target
// is removed again and the restorer forgets the path; a target directory
// that existed stays. The staging directory is removed in every case.
// Errors: ErrInvalidBackup when the input path is blank or the archive fails
// a check, before the target is touched; "resolve input path: <cause>"; the
// errors of openTarget; "create staging dir: <cause>"; the errors of
// RestoreFiles as they are; the restorer's error as it is; "verify restored
// repo: <cause>"; ErrIntegrityFailed when the verify reports issues, with
// the result (and its issues) beside the error. Every other error comes
// with a zero result.
// Concurrency: see RestoreService.
//
// Time: O(A + V) | Space: O(e + k), where A is the uncompressed size of the
// archive, V the cost of the integrity verify, e the number of entries and k
// the size of backup.json.
func (s *RestoreService) Restore(ctx context.Context, opts RestoreOptions) (RestoreResult, error) {
	absInput, err := s.resolveInput(opts.InputPath)
	if err != nil {
		return RestoreResult{}, err
	}
	absTarget, undo, err := s.openTarget(ctx, opts.TargetPath)
	if err != nil {
		return RestoreResult{}, err
	}
	stagingDir, removeStaging, err := s.files.Scratch(ctx, "ledgerdb-restore-")
	if err != nil {
		return RestoreResult{}, fmt.Errorf("create staging dir: %w", err)
	}
	defer removeStaging()
	archive, err := s.extract(ctx, absInput, stagingDir)
	if err != nil {
		return RestoreResult{}, err
	}

	// From here on the target is written: anything but success undoes it,
	// a panic included.
	committed := false
	defer func() {
		if !committed {
			undo()
			s.forgetRepo(absTarget)
		}
	}()
	if err := s.restorer.RestoreBundle(ctx, archive.bundlePath, absTarget); err != nil {
		return RestoreResult{}, err
	}
	if err := s.files.Install(ctx, absTarget, archive.repoFiles); err != nil {
		return RestoreResult{}, err
	}
	result := RestoreResult{
		TargetPath:            absTarget,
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
	if opts.SkipVerify {
		result.IntegritySkipped = true
		committed = true
		return result, nil
	}

	verify, err := s.verifier.Verify(ctx, absTarget, integrityapp.VerifyOptions{Deep: true})
	if err != nil {
		return RestoreResult{}, fmt.Errorf("verify restored repo: %w", err)
	}
	result.Streams, result.IntegrityValid, result.Issues = verify.Streams, verify.Valid, verify.Issues
	if len(verify.Issues) > 0 {
		return result, fmt.Errorf("%w: %d issue(s) in %d stream(s)",
			ErrIntegrityFailed, len(verify.Issues), verify.Streams)
	}
	committed = true
	return result, nil
}

// VerifyBackup proves that the archive at inputPath can be restored: it
// checks every recorded hash, restores into a temporary directory, runs a
// deep integrity verify there and removes the copy.
//
// Guarantees: the temporary directory is removed and the restorer forgets
// the repository restored into it, whatever happens.
// Errors: those of Restore, and "create verify dir: <cause>". When the
// restored repository fails verification the report (with its issues) is
// returned together with an error wrapping ErrIntegrityFailed; any other
// error comes with a zero report.
// Concurrency: see RestoreService.
//
// Time: O(A + V) | Space: O(e + k), as for Restore: A is the uncompressed
// size of the archive, V the cost of the integrity verify, e the number of
// entries and k the size of backup.json.
func (s *RestoreService) VerifyBackup(ctx context.Context, inputPath string) (BackupVerifyResult, error) {
	absInput, err := s.resolveInput(inputPath)
	if err != nil {
		return BackupVerifyResult{}, err
	}
	tmpDir, removeTmp, err := s.files.Scratch(ctx, "ledgerdb-backup-verify-")
	if err != nil {
		return BackupVerifyResult{}, fmt.Errorf("create verify dir: %w", err)
	}
	target := filepath.Join(tmpDir, "repo")
	defer func() {
		removeTmp()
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

// resolveInput returns the absolute path of the archive a caller names.
//
// Errors: ErrInvalidBackup, "input path required", for a blank path;
// "resolve input path: <cause>".
//
// Time: O(n) | Space: O(n), where n is the length of input.
func (s *RestoreService) resolveInput(input string) (string, error) {
	input = strings.TrimSpace(input)
	if input == "" {
		return "", fmt.Errorf("%w: input path required", ErrInvalidBackup)
	}
	absInput, err := s.files.Abs(input)
	if err != nil {
		return "", fmt.Errorf("resolve input path: %w", err)
	}
	return absInput, nil
}

// openTarget resolves the directory a restore writes to, target or, when it
// is blank, restored-<UTC time to the second> in the working directory, and
// returns its absolute path with the undo of RestoreFiles.Target.
//
// Guarantees: the target is absent or an empty directory; nothing is written
// to it.
// Errors: "resolve target path: <cause>"; the error of RestoreFiles.Target as
// it is; "target <path> exists and is not a directory"; "target <path> is
// not empty". None wraps a sentinel of this package.
//
// Time: O(n + d) | Space: O(n + d), where n is the length of the path and d
// the number of entries of a directory already there (Target lists them).
func (s *RestoreService) openTarget(ctx context.Context, target string) (string, func(), error) {
	target = strings.TrimSpace(target)
	if target == "" {
		target = "restored-" + s.clock.Now().UTC().Format("20060102T150405Z")
	}
	absTarget, err := s.files.Abs(target)
	if err != nil {
		return "", nil, fmt.Errorf("resolve target path: %w", err)
	}
	state, undo, err := s.files.Target(ctx, absTarget)
	if err != nil {
		return "", nil, err
	}
	switch state {
	case TargetNotDir:
		return "", nil, fmt.Errorf("target %s exists and is not a directory", absTarget)
	case TargetNotEmpty:
		return "", nil, fmt.Errorf("target %s is not empty", absTarget)
	}
	return absTarget, undo, nil
}

// forgetRepo tells a restorer that caches handles per repository path that
// the repository at target is gone; other restorers keep nothing to forget.
func (s *RestoreService) forgetRepo(target string) {
	if forgetter, ok := s.restorer.(RepoForgetter); ok {
		forgetter.ForgetRepo(target)
	}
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
// regular file), before any of its bytes is read, and records where it goes.
// The checks run in this order: a safe name (checkEntryName), a name not seen
// before, a regular file; then backup.json is kept in memory, repo.bundle and
// the repository files (the v1 db.yaml, and repo/<path> for the files
// isRestorableRepoFile accepts) are staged, and everything else, the sidecar
// included, is only hashed: v1 readers skipped entries they did not know, and
// v2 archives must list every entry, which finish enforces. The kinds of
// entry stay a switch: each one is handled by different steps, not by
// different data.
//
// Errors: ErrInvalidBackup, wrapped with the reason, for an unsafe or
// duplicate name, an entry that is not a regular file (links in particular
// could point the extraction outside the staging directory), and a repo/
// entry that is not a restorable repository file or not a local path here.
//
// Time: O(n) | Space: O(n), where n is the length of name.
func (x *extraction) plan(name, kind string) (EntryPlan, error) {
	if err := checkEntryName(name); err != nil {
		return EntryPlan{}, invalidf("%v", err)
	}
	if _, dup := x.seen[name]; dup {
		return EntryPlan{}, invalidf("duplicate entry %q", name)
	}
	x.seen[name] = struct{}{}
	if kind != "" {
		return EntryPlan{}, invalidf("entry %q is not a regular file (type %s)", name, kind)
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
			return EntryPlan{}, invalidf("entry %q is not a restorable repository file", name)
		}
		local, err := filepath.Localize(rel)
		if err != nil {
			return EntryPlan{}, invalidf("entry %q: %v", name, err)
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
//
// Time: O(1) amortized | Space: O(1) amortized.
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
		return extractedArchive{}, invalidf("missing %s", BackupManifestName)
	}
	var manifest BackupManifest
	if err := json.Unmarshal(manifestData, &manifest); err != nil {
		return extractedArchive{}, invalidf("parse %s: %v", BackupManifestName, err)
	}
	if x.bundlePath == "" {
		return extractedArchive{}, invalidf("missing %s", BackupBundleName)
	}
	version := manifest.FormatVersion
	if version == 0 {
		return extractedArchive{}, invalidf("format_version missing")
	}
	if version < BackupFormatV1 || version > BackupFormatVersion {
		return extractedArchive{}, invalidf("unsupported format_version %d (this ledgerdb reads %d to %d)",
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
		return 0, invalidf("bundle hash mismatch (expected %s got %s)", manifest.BundleHash, bundle.SHA256)
	}
	if manifest.BundleSize != 0 && manifest.BundleSize != bundle.Size {
		return 0, invalidf("bundle size mismatch (expected %d got %d)", manifest.BundleSize, bundle.Size)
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
		return 0, invalidf("%s lists no files", BackupManifestName)
	}
	listed := make(map[string]struct{}, len(manifest.Files))
	for _, want := range manifest.Files {
		if _, dup := listed[want.Name]; dup {
			return 0, invalidf("%s lists %q twice", BackupManifestName, want.Name)
		}
		listed[want.Name] = struct{}{}
		got, ok := files[want.Name]
		if !ok {
			return 0, invalidf("%q is listed in %s but missing from the archive", want.Name, BackupManifestName)
		}
		if got.Size != want.Size {
			return 0, invalidf("%s: size mismatch (manifest %d, archive %d)", want.Name, want.Size, got.Size)
		}
		if !strings.EqualFold(got.SHA256, want.SHA256) {
			return 0, invalidf("%s: sha256 mismatch (manifest %s, archive %s)", want.Name, want.SHA256, got.SHA256)
		}
	}
	for _, name := range order {
		if _, ok := listed[name]; !ok {
			return 0, invalidf("entry %q is not listed in %s", name, BackupManifestName)
		}
	}
	if manifest.BundleHash != "" && !strings.EqualFold(manifest.BundleHash, files[BackupBundleName].SHA256) {
		return 0, invalidf("bundle_hash does not match the archived bundle")
	}
	return len(manifest.Files), nil
}

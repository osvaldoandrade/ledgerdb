package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/go-git/go-git/v5"
	repoapp "github.com/osvaldoandrade/ledgerdb/internal/app/repo"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// ManifestSource tells where the manifest returned by ResolveManifest came from.
type ManifestSource string

// The sources of a manifest. The SDK tells them apart (a detected or file
// manifest binds the client's options, a default one does not).
const (
	// ManifestSourceFile: db.yaml exists and is authoritative.
	ManifestSourceFile ManifestSource = "file"
	// ManifestSourceDetected: db.yaml is missing; layout and history mode were
	// detected from the documents on refs/heads/main.
	ManifestSourceDetected ManifestSource = "detected"
	// ManifestSourceDefault: db.yaml is missing and there is nothing to detect
	// (no documents yet, or not a repository); current defaults apply.
	ManifestSourceDefault ManifestSource = "default"
)

// ManifestFile is db.yaml as found on disk, parsed leniently so a damaged
// file can be repaired without losing its valid fields.
type ManifestFile struct {
	Exists bool
	// Manifest holds every field that parsed. Absent fields get the usual
	// defaults; fields that failed to parse are left empty.
	Manifest domain.Manifest
	// Problems lists the fields that failed to parse, in file order.
	Problems []error
}

// renderManifest writes manifest, its defaults filled in, as db.yaml: one
// "key: value" line per field, in a fixed order.
//
// Guarantees: the name is put on one line, runs of white space becoming one
// space; created_at, when set, is written in UTC with the nanoseconds it
// has; applied_migrations, when there are any, are joined by commas,
// unescaped. Values are written as given, valid or not: the bytes are
// pinned by TestCharacterizationManifestBytes.
//
// Time: O(n) | Space: O(n), where n is the size of the result.
func renderManifest(manifest domain.Manifest) string {
	manifest = manifest.WithDefaults()
	var b strings.Builder
	// One line per key: a line break in the name would inject keys.
	fmt.Fprintf(&b, "version: %d\nname: %s\nstream_layout: %s\nhistory_mode: %s\n", manifest.Version,
		strings.Join(strings.Fields(manifest.Name), " "), manifest.StreamLayout, manifest.HistoryMode)
	if !manifest.CreatedAt.IsZero() {
		b.WriteString("created_at: " + manifest.CreatedAt.UTC().Format(time.RFC3339Nano) + "\n")
	}
	if len(manifest.AppliedMigrations) > 0 {
		b.WriteString("applied_migrations: " + strings.Join(manifest.AppliedMigrations, ",") + "\n")
	}
	return b.String()
}

// parseManifestFields parses every line it can. Invalid values are reported
// in problems and left empty (not defaulted), so callers can tell "absent"
// (which has a meaning, e.g. a v1 manifest without stream_layout is flat)
// from "unreadable".
//
// The file is read line by line as "key: value", the first colon splitting
// the two and both trimmed. Keys match exactly (lower case) and the last
// value of a key wins; lines without a colon and unknown keys, comments
// among them, are skipped; a comment after a value is part of the value.
// Absent fields get the defaults of domain.Manifest. For the same reason as
// above, the layout is unknown (empty) when the version cannot be read and
// no layout is given. TestCharacterizationManifestLenientReading pins all of
// this.
//
// Guarantees: one problem per value that cannot be read, "parse manifest
// <key>: <cause>", in file order.
// Concurrency: pure.
// Why lenient: `ledgerdb repair manifest` rebuilds a damaged file from the
// fields that still read.
//
// Time: O(n) | Space: O(n), where n is len(data): every CLI start-up pays it
// (ResolveManifest), so it copies data once and allocates otherwise only the
// problems and the migration list.
func parseManifestFields(data []byte) (domain.Manifest, []error) {
	var manifest domain.Manifest
	var problems []error
	// badVersion, badLayout and badMode record that the last value of their
	// key could not be read; layoutSeen that stream_layout was given at all.
	var badVersion, badLayout, badMode, layoutSeen bool
	for line := range strings.SplitSeq(string(data), "\n") {
		key, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		key, value = strings.TrimSpace(key), strings.TrimSpace(value)
		var err error
		switch key {
		case "version":
			var version int
			if version, err = strconv.Atoi(value); err == nil {
				manifest.Version = version
			}
			badVersion = err != nil
		case "name":
			manifest.Name = value
		case "stream_layout":
			var layout domain.StreamLayout
			if layout, err = domain.ParseStreamLayout(value); err == nil {
				manifest.StreamLayout = layout
			}
			layoutSeen, badLayout = true, err != nil
		case "history_mode":
			var mode domain.HistoryMode
			if mode, err = domain.ParseHistoryMode(value); err == nil {
				manifest.HistoryMode = mode
			}
			badMode = err != nil
		case "created_at":
			if value == "" {
				continue
			}
			var at time.Time
			if at, err = time.Parse(time.RFC3339Nano, value); err == nil {
				manifest.CreatedAt = at.UTC()
			}
		case "applied_migrations":
			if value == "" {
				continue
			}
			parts := strings.Split(value, ",")
			migrations := make([]string, 0, len(parts))
			for _, part := range parts {
				if name := strings.TrimSpace(part); name != "" {
					migrations = append(migrations, name)
				}
			}
			manifest.AppliedMigrations = migrations
		}
		if err != nil {
			problems = append(problems, fmt.Errorf("parse manifest %s: %w", key, err))
		}
	}

	manifest = manifest.WithDefaults()
	// An absent stream_layout means flat for v1 and sharded for v2, so it is
	// unknown when the version itself is unreadable.
	if badLayout || (badVersion && !layoutSeen) {
		manifest.StreamLayout = ""
	}
	if badMode {
		manifest.HistoryMode = ""
	}
	return manifest, problems
}

// parseManifest is parseManifestFields for the callers that take a valid
// file only: the manifest, or the first problem.
//
// Errors: the first problem of parseManifestFields, with a zero manifest.
//
// Time: O(n) | Space: O(n), where n is len(data).
func parseManifest(data []byte) (domain.Manifest, error) {
	manifest, problems := parseManifestFields(data)
	if len(problems) > 0 {
		return domain.Manifest{}, problems[0]
	}
	return manifest, nil
}

// ResolveManifest returns the manifest of the repository at repoPath and
// where it came from. db.yaml is authoritative when present. When it is
// missing (db.yaml is not versioned, so every git clone lacks it) the layout
// and history mode are detected from the documents: assuming the flat
// layout would hide every document of a sharded repository.
//
// It keeps apart the two spellings of the repository: repoPath, the path
// the driver resolved, which format detection opens (through the handle of
// rt) and whose base name names an inferred manifest; and given, the path
// as the user wrote it, through which db.yaml is read and which the advice
// of the errors quotes, so that the user reads back what they typed.
// Without db.yaml it detects the format with DetectStreamFormat: detected →
// that format; nothing to detect (no documents, or repoPath is not a
// repository yet) → current defaults (sharded/append); collections that
// disagree → an error wrapping ErrFormatAmbiguous that explains how to
// write db.yaml with `ledgerdb repair manifest`.
//
// Requires: given names the directory repoPath names (repoPath is given
// resolved), or is repoPath itself.
// Errors: ReadManifestFile's; the first problem of a db.yaml that does not
// read, wrapped, followed by the advice to fix the file or to rewrite it
// with `ledgerdb repair manifest`, which quotes given; inferManifest's.
// Each comes with a zero manifest and no source.
// Concurrency: db.yaml is read without a lock; detection holds the handle of
// repoPath.
//
// Time: O(m + c·w) | Space: O(m + w), where m is the size of db.yaml and c
// and w are as in DetectStreamFormat, which runs only without db.yaml.
func (rt *Runtime) ResolveManifest(ctx context.Context, repoPath, given string) (domain.Manifest, ManifestSource, error) {
	manifest, source, _, err := rt.ResolveManifestFound(ctx, repoPath, given)
	return manifest, source, err
}

// ResolveManifestFound is ResolveManifest for a caller that must tell the
// two cases of ManifestSourceDefault apart: found is false when db.yaml is
// missing and repoPath holds no repository, and true whenever something
// answered, db.yaml or the repository the detection opened, a repository
// without documents included. The SDK asks: a client made where no
// repository is reads the format of the one that is made there later, and
// one made on a repository that says nothing keeps the defaults.
//
// Requires, guarantees, errors (each with found false) and concurrency:
// those of ResolveManifest, which is this call without its third answer.
// Why a second method and no fourth source: the CLI prints the source, and
// both cases are the defaults to it; what tells them apart is known here
// for nothing, where a caller would read the repository once more for it.
//
// Time: O(m + c·w) | Space: O(m + w), as ResolveManifest.
func (rt *Runtime) ResolveManifestFound(ctx context.Context, repoPath, given string) (domain.Manifest, ManifestSource, bool, error) {
	file, err := ReadManifestFile(given)
	if err != nil {
		return domain.Manifest{}, "", false, err
	}
	if file.Exists {
		if len(file.Problems) > 0 {
			return domain.Manifest{}, "", false, fmt.Errorf("%w (fix %s or rewrite it with `ledgerdb --repo %s repair manifest`)",
				file.Problems[0], domain.ManifestFileName, given)
		}
		return file.Manifest, ManifestSourceFile, true, nil
	}
	return rt.inferManifestFound(ctx, repoPath, given, false)
}

// inferManifest builds the manifest of a repository without db.yaml: the
// current version, the base name of repoPath as name, and the format
// DetectStreamFormat finds in repoPath, or the current defaults (sharded,
// append) when there is nothing to detect. cloned says that the repository
// was cloned just now, by Runtime.Clone: the sample then first refuses a
// main no fetch would have brought in (sampleStreamFormat).
//
// Requires: repoPath and given as in ResolveManifest.
// Errors: one that wraps domain.ErrFormatAmbiguous, names given and says how
// to write db.yaml with `ledgerdb --repo <given> repair manifest`, when
// collections disagree; with cloned, the refusal of the sample, wrapping
// domain.ErrInvalidCollectionName, as it is, which is the text a fetch
// gives it; any other failure of the detection, wrapped (that of the blank
// path among them). A path that is not a repository is not an error.
//
// Time: O(c·w) | Space: O(w), with c and w as in DetectStreamFormat.
func (rt *Runtime) inferManifest(ctx context.Context, repoPath, given string, cloned bool) (domain.Manifest, ManifestSource, error) {
	manifest, source, _, err := rt.inferManifestFound(ctx, repoPath, given, cloned)
	return manifest, source, err
}

// inferManifestFound is inferManifest with one answer more: found is false
// when repoPath holds no repository, which is no error and gives the
// defaults, and true when the detection opened one, whatever it found
// there. inferManifest says what is built and returned; the clone calls
// that one, and ResolveManifestFound this one.
//
// Errors: those of inferManifest, each with found false.
//
// Time: O(c·w) | Space: O(w), with c and w as in DetectStreamFormat.
func (rt *Runtime) inferManifestFound(ctx context.Context, repoPath, given string, cloned bool) (domain.Manifest, ManifestSource, bool, error) {
	manifest := domain.Manifest{
		Version:      domain.ManifestVersion,
		Name:         filepath.Base(repoPath),
		StreamLayout: domain.DefaultStreamLayout,
		HistoryMode:  domain.DefaultHistoryMode,
	}

	format, err := rt.sampleStreamFormat(ctx, repoPath, cloned)
	switch {
	case errors.Is(err, git.ErrRepositoryNotExists):
		// Not a repository (yet): the command itself reports that, and
		// commands that need no repository keep working.
		return manifest, ManifestSourceDefault, false, nil
	case cloned && errors.Is(err, domain.ErrInvalidCollectionName):
		return domain.Manifest{}, "", false, err
	case errors.Is(err, domain.ErrFormatAmbiguous):
		return domain.Manifest{}, "", false, fmt.Errorf(
			"%s is missing in %s and %w; choose the format and write it with "+
				"`ledgerdb --repo %s repair manifest --layout <flat|sharded> --history-mode <append|amend> --force`",
			domain.ManifestFileName, given, err, given)
	case err != nil:
		return domain.Manifest{}, "", false, fmt.Errorf("detect stream format: %w", err)
	case !format.Found:
		return manifest, ManifestSourceDefault, true, nil
	}

	manifest.StreamLayout = format.Layout
	manifest.HistoryMode = format.HistoryMode
	return manifest, ManifestSourceDetected, true, nil
}

// ManifestRepair is the repoapp.ManifestRepairStore of one repository: what
// `ledgerdb repair manifest` reads of it, the format of its documents and
// db.yaml as it stands, and the db.yaml it writes, each in the vocabulary of
// the repair use case.
//
// Invariants: made by Runtime.NewManifestRepair; rt is never nil, and
// repoPath is used as given, as a Store uses its path (the path the driver
// resolved).
// Concurrency: never changes after NewManifestRepair, so its methods may be
// called from any goroutine; db.yaml is read without a lock and replaced
// atomically, so a reader sees the old file or the new one.
// Why not a Store: the repair works on a repository whose db.yaml may be
// missing or damaged, and needs neither the options of a store nor any of
// its writes.
type ManifestRepair struct {
	// rt holds the handle format detection reads the documents through.
	rt *Runtime
	// repoPath is the repository every method works on.
	repoPath string
}

// NewManifestRepair returns the manifest repair adapter of rt for the
// repository at repoPath, which shares the handle of the stores of rt bound
// to the same path.
func (rt *Runtime) NewManifestRepair(repoPath string) *ManifestRepair {
	return &ManifestRepair{rt: rt, repoPath: repoPath}
}

// DetectFormat samples the documents of the repository on main (see
// Runtime.DetectStreamFormat). Documents that disagree are not an error:
// they come back Ambiguous, with the text of the error that wraps
// domain.ErrFormatAmbiguous as Detail, so that the repair can say how they
// disagree and still write the format its caller chose.
//
// Errors: DetectStreamFormat's others, as they are, with a zero format.
// Concurrency: holds the handle of the repository while it reads.
//
// Time: O(c·w) | Space: O(w), with c and w as in DetectStreamFormat.
func (m *ManifestRepair) DetectFormat(ctx context.Context) (repoapp.DetectedFormat, error) {
	format, err := m.rt.DetectStreamFormat(ctx, m.repoPath)
	if errors.Is(err, domain.ErrFormatAmbiguous) {
		return repoapp.DetectedFormat{Ambiguous: true, Detail: err.Error()}, nil
	}
	if err != nil {
		return repoapp.DetectedFormat{}, err
	}
	return repoapp.DetectedFormat{
		Found:       format.Found,
		Layout:      format.Layout,
		HistoryMode: format.HistoryMode,
		Ref:         format.Ref,
		Collections: format.Collections,
	}, nil
}

// ReadManifestFile reads db.yaml of the repository leniently (see the
// package function ReadManifestFile), the problems of its fields as their
// texts, in file order; a missing file is not an error.
//
// Errors: ctx.Err() itself, before the file is read; the I/O errors of
// ReadManifestFile, as they are.
// Concurrency: reads without a lock (see ManifestRepair).
//
// Time: O(m) | Space: O(m), where m is the size of db.yaml.
func (m *ManifestRepair) ReadManifestFile(ctx context.Context) (repoapp.ManifestFile, error) {
	if err := ctx.Err(); err != nil {
		return repoapp.ManifestFile{}, err
	}
	file, err := ReadManifestFile(m.repoPath)
	if err != nil {
		return repoapp.ManifestFile{}, err
	}
	out := repoapp.ManifestFile{Exists: file.Exists, Manifest: file.Manifest}
	for _, problem := range file.Problems {
		out.Problems = append(out.Problems, problem.Error())
	}
	return out, nil
}

// ReplaceManifest writes manifest as db.yaml of the repository, replacing
// the file atomically (see WriteManifestFile), with the flush primitives of
// the runtime.
//
// Errors: ctx.Err() itself, before anything is written; those of
// WriteManifestFile, as they are.
// Concurrency: see ManifestRepair.
//
// Time: O(m) | Space: O(m), where m is the size of db.yaml.
func (m *ManifestRepair) ReplaceManifest(ctx context.Context, manifest domain.Manifest) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return writeManifestFile(m.rt.persistFile(true), m.repoPath, manifest, true)
}

// ReadManifestFile reads db.yaml leniently. A missing file is not an error
// (Exists is false); only I/O failures are.
//
// Errors: the error of reading the file, wrapped, that of a db.yaml that is
// a directory among them.
//
// Time: O(m) | Space: O(m), where m is the size of db.yaml.
func ReadManifestFile(path string) (ManifestFile, error) {
	data, err := os.ReadFile(filepath.Join(path, domain.ManifestFileName))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ManifestFile{}, nil
		}
		return ManifestFile{}, fmt.Errorf("read manifest: %w", err)
	}
	manifest, problems := parseManifestFields(data)
	return ManifestFile{Exists: true, Manifest: manifest, Problems: problems}, nil
}

// WriteManifestFile writes db.yaml atomically (temp file, fsync, rename), so
// concurrent readers never observe a torn manifest. With replace false it
// refuses to touch an existing db.yaml (the error wraps os.ErrExist). Only
// tests call it (TestCharacterizationManifestBytes pins its bytes): the
// clone and the repair, which put a new file in place, call
// writeManifestFile with the flushes of their runtime; init and the
// migrations write through Store.WriteManifest, which keeps what the file
// there has.
//
// Guarantees: db.yaml holds renderManifest's bytes, with mode 0644, or keeps
// its old content; the temp file (db.yaml.tmp-<random>) never stays behind;
// the directory is not created, and its absence is an error wrapping
// os.ErrNotExist; the file is flushed before the rename and the rename on a
// best-effort basis after it, at every durability, with the primitives of
// the platform (platform.WriteFileAtomic). The check of replace false is
// not atomic with the rename: a db.yaml created in between is replaced.
// Errors: one that wraps os.ErrExist and names the path of db.yaml when
// replace is false and the file exists; every other failure, wrapped.
// Concurrency: no lock: writers race and the last rename wins, whole.
//
// Time: O(n) | Space: O(n), where n is the size of the manifest.
func WriteManifestFile(path string, manifest domain.Manifest, replace bool) error {
	return writeManifestFile((&Runtime{durability: objstore.PlatformOps()}).persistFile(true), path, manifest, replace)
}

// writeManifestFile is WriteManifestFile with the two flushes as persist
// performs them: the repair and the clone pass their runtime's
// (Runtime.persistFile).
//
// Guarantees, errors and concurrency: those of WriteManifestFile.
//
// Time: O(n) | Space: O(n), where n is the size of the manifest.
func writeManifestFile(persist platform.Persist, path string, manifest domain.Manifest, replace bool) error {
	target := filepath.Join(path, domain.ManifestFileName)
	if !replace {
		if _, err := os.Lstat(target); err == nil {
			return fmt.Errorf("write manifest: %s: %w", target, os.ErrExist)
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("write manifest: %w", err)
		}
	}
	if _, err := platform.WriteFileAtomic(target, domain.ManifestFileName+".tmp-*", []byte(renderManifest(manifest)), 0o644, persist); err != nil {
		return fmt.Errorf("write manifest: %w", err)
	}
	return nil
}

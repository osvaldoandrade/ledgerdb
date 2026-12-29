package gitrepo

import (
	"context"
	"crypto/rand"
	"encoding/hex"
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
// and history mode are detected from the documents instead of assuming the
// legacy flat layout, which used to hide every document of a sharded
// repository.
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
// read, followed by " (fix db.yaml or rewrite it with `ledgerdb --repo
// <given> repair manifest`)"; inferManifest's. Each comes with a zero
// manifest and no source.
// Concurrency: db.yaml is read without a lock; detection holds the handle of
// repoPath.
//
// Time: O(m + c·w) | Space: O(m + w), where m is the size of db.yaml and c
// and w are as in DetectStreamFormat, which runs only without db.yaml.
func (rt *Runtime) ResolveManifest(ctx context.Context, repoPath, given string) (domain.Manifest, ManifestSource, error) {
	file, err := ReadManifestFile(given)
	if err != nil {
		return domain.Manifest{}, "", err
	}
	if file.Exists {
		if len(file.Problems) > 0 {
			return domain.Manifest{}, "", fmt.Errorf("%w (fix %s or rewrite it with `ledgerdb --repo %s repair manifest`)",
				file.Problems[0], domain.ManifestFileName, given)
		}
		return file.Manifest, ManifestSourceFile, nil
	}
	return rt.inferManifest(ctx, repoPath, given)
}

// inferManifest builds the manifest of a repository without db.yaml: the
// current version, the base name of repoPath as name, and the format
// DetectStreamFormat finds in repoPath, or the current defaults (sharded,
// append) when there is nothing to detect.
//
// Requires: repoPath and given as in ResolveManifest.
// Errors: one that wraps domain.ErrFormatAmbiguous, names given and says how
// to write db.yaml with `ledgerdb --repo <given> repair manifest`, when
// collections disagree; "detect stream format: <cause>" for any other
// failure (the blank path among them: "open git repo: empty path"). A path
// that is not a repository is not an error.
//
// Time: O(c·w) | Space: O(w), with c and w as in DetectStreamFormat.
func (rt *Runtime) inferManifest(ctx context.Context, repoPath, given string) (domain.Manifest, ManifestSource, error) {
	manifest := domain.Manifest{
		Version:      domain.ManifestVersion,
		Name:         filepath.Base(repoPath),
		StreamLayout: domain.DefaultStreamLayout,
		HistoryMode:  domain.DefaultHistoryMode,
	}

	format, err := rt.DetectStreamFormat(ctx, repoPath)
	switch {
	case errors.Is(err, git.ErrRepositoryNotExists):
		// Not a repository (yet): the command itself reports that, and
		// commands that need no repository keep working.
		return manifest, ManifestSourceDefault, nil
	case errors.Is(err, domain.ErrFormatAmbiguous):
		return domain.Manifest{}, "", fmt.Errorf(
			"%s is missing in %s and %w; choose the format and write it with "+
				"`ledgerdb --repo %s repair manifest --layout <flat|sharded> --history-mode <append|amend> --force`",
			domain.ManifestFileName, given, err, given)
	case err != nil:
		return domain.Manifest{}, "", fmt.Errorf("detect stream format: %w", err)
	case !format.Found:
		return manifest, ManifestSourceDefault, nil
	}

	manifest.StreamLayout = format.Layout
	manifest.HistoryMode = format.HistoryMode
	return manifest, ManifestSourceDetected, nil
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
//
// Time: O(1) | Space: O(1).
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
// the file atomically (see WriteManifestFile).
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
	return WriteManifestFile(m.repoPath, manifest, true)
}

// ReadManifestFile reads db.yaml leniently. A missing file is not an error
// (Exists is false); only I/O failures are.
//
// Errors: "read manifest: <cause>", among them a db.yaml that is a
// directory.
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
// refuses to touch an existing db.yaml (the error wraps os.ErrExist).
//
// Guarantees: db.yaml holds renderManifest's bytes, with mode 0644, or keeps
// its old content; the temp file (db.yaml.tmp-<12 hex digits>) never stays
// behind; the directory is not created, and its absence is an error
// wrapping os.ErrNotExist; the rename is flushed on a best-effort basis
// (syncDirFull, its error dropped: the rename already happened, and a
// failed flush cannot undo it). The check of replace false is not atomic
// with the rename: a db.yaml created in between is replaced.
// Errors: "write manifest: <path of db.yaml>: file already exists", wrapping
// os.ErrExist, when replace is false; "write manifest: <cause>" for every
// other failure.
// Concurrency: no lock: writers race and the last rename wins, whole.
// Why not writeFileAtomic: db.yaml keeps mode 0644, which a file made by
// os.CreateTemp (0600) would not have.
//
// Time: O(n) | Space: O(n), where n is the size of the manifest.
func WriteManifestFile(path string, manifest domain.Manifest, replace bool) error {
	target := filepath.Join(path, domain.ManifestFileName)
	if !replace {
		if _, err := os.Lstat(target); err == nil {
			return fmt.Errorf("write manifest: %s: %w", target, os.ErrExist)
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("write manifest: %w", err)
		}
	}

	suffix := make([]byte, 6)
	if _, err := rand.Read(suffix); err != nil {
		return fmt.Errorf("write manifest: %w", err)
	}
	tmp := target + ".tmp-" + hex.EncodeToString(suffix)
	if err := writeManifestTemp(tmp, []byte(renderManifest(manifest))); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("write manifest: %w", err)
	}
	if err := os.Rename(tmp, target); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("write manifest: %w", err)
	}
	_ = syncDirFull(path)
	return nil
}

// writeManifestTemp creates the file path, which must not exist yet, with
// mode 0644, writes data to it and flushes it to disk.
//
// Errors: the operating system's, unwrapped (one wrapping os.ErrExist when
// path exists). The file is closed in every case, but a partial one stays
// on disk for the caller to remove.
//
// Time: O(n) | Space: O(1), where n is len(data).
func writeManifestTemp(path string, data []byte) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	if _, err := file.Write(data); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	return file.Close()
}

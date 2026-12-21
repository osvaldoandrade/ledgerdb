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
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// ManifestFileName is the repository manifest. It lives next to the bare
// repository's refs and objects, outside git history, so `git clone` never
// carries it: readers must cope with its absence.
const ManifestFileName = "db.yaml"

// ManifestSource tells where the manifest returned by ResolveManifest came from.
type ManifestSource string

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

func renderManifest(manifest domain.Manifest) string {
	manifest = manifest.WithDefaults()
	createdAt := ""
	if !manifest.CreatedAt.IsZero() {
		createdAt = manifest.CreatedAt.UTC().Format(time.RFC3339Nano)
	}

	var builder strings.Builder
	fmt.Fprintf(&builder, "version: %d\n", manifest.Version)
	builder.WriteString("name: ")
	// One line per key: a line break in the name would inject keys.
	builder.WriteString(strings.Join(strings.Fields(manifest.Name), " "))
	builder.WriteString("\n")
	builder.WriteString("stream_layout: ")
	builder.WriteString(string(manifest.StreamLayout))
	builder.WriteString("\n")
	builder.WriteString("history_mode: ")
	builder.WriteString(string(manifest.HistoryMode))
	builder.WriteString("\n")
	if createdAt != "" {
		builder.WriteString("created_at: ")
		builder.WriteString(createdAt)
		builder.WriteString("\n")
	}
	if len(manifest.AppliedMigrations) > 0 {
		builder.WriteString("applied_migrations: ")
		builder.WriteString(strings.Join(manifest.AppliedMigrations, ","))
		builder.WriteString("\n")
	}
	return builder.String()
}

// parseManifestFields parses every line it can. Invalid values are reported
// in problems and left empty (not defaulted), so callers can tell "absent"
// (which has a meaning, e.g. a v1 manifest without stream_layout is flat)
// from "unreadable".
func parseManifestFields(data []byte) (domain.Manifest, []error) {
	lines := strings.Split(string(data), "\n")
	manifest := domain.Manifest{}
	var problems []error
	invalidVersion := false
	invalidLayout := false
	invalidMode := false
	layoutSeen := false

	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}

		parts := strings.SplitN(line, ":", 2)
		if len(parts) != 2 {
			continue
		}

		key := strings.TrimSpace(parts[0])
		value := strings.TrimSpace(parts[1])

		switch key {
		case "version":
			version, err := strconv.Atoi(value)
			if err != nil {
				problems = append(problems, fmt.Errorf("parse manifest version: %w", err))
				invalidVersion = true
				continue
			}
			manifest.Version = version
			invalidVersion = false
		case "name":
			manifest.Name = value
		case "stream_layout":
			layoutSeen = true
			layout, err := domain.ParseStreamLayout(value)
			if err != nil {
				problems = append(problems, fmt.Errorf("parse manifest stream_layout: %w", err))
				invalidLayout = true
				continue
			}
			manifest.StreamLayout = layout
			invalidLayout = false
		case "history_mode":
			mode, err := domain.ParseHistoryMode(value)
			if err != nil {
				problems = append(problems, fmt.Errorf("parse manifest history_mode: %w", err))
				invalidMode = true
				continue
			}
			manifest.HistoryMode = mode
			invalidMode = false
		case "created_at":
			if value == "" {
				continue
			}
			parsed, err := time.Parse(time.RFC3339Nano, value)
			if err != nil {
				problems = append(problems, fmt.Errorf("parse manifest created_at: %w", err))
				continue
			}
			manifest.CreatedAt = parsed.UTC()
		case "applied_migrations":
			if value == "" {
				continue
			}
			parts := strings.Split(value, ",")
			migrations := make([]string, 0, len(parts))
			for _, part := range parts {
				name := strings.TrimSpace(part)
				if name != "" {
					migrations = append(migrations, name)
				}
			}
			manifest.AppliedMigrations = migrations
		}
	}

	manifest = manifest.WithDefaults()
	// An absent stream_layout means flat for v1 and sharded for v2, so it is
	// unknown when the version itself is unreadable.
	if invalidLayout || (invalidVersion && !layoutSeen) {
		manifest.StreamLayout = ""
	}
	if invalidMode {
		manifest.HistoryMode = ""
	}
	return manifest, problems
}

func parseManifest(data []byte) (domain.Manifest, error) {
	manifest, problems := parseManifestFields(data)
	if len(problems) > 0 {
		return domain.Manifest{}, problems[0]
	}
	return manifest, nil
}

// LoadManifest returns the repository manifest. db.yaml is authoritative
// when present. When it is missing (db.yaml is not versioned, so every git
// clone lacks it) the layout and history mode are detected from the
// documents instead of assuming the legacy flat layout, which used to hide
// every document of a sharded repository. See ResolveManifest.
func LoadManifest(path string) (domain.Manifest, error) {
	manifest, _, err := ResolveManifest(context.Background(), path)
	return manifest, err
}

// ResolveManifest is LoadManifest that also reports where the manifest came
// from. Without db.yaml it detects the format with DetectStreamFormat:
// detected → that format; nothing to detect (no documents, or path is not a
// repository yet) → current defaults (sharded/append); collections that
// disagree → an error wrapping ErrFormatAmbiguous that explains how to write
// db.yaml with `ledgerdb repair manifest`.
func ResolveManifest(ctx context.Context, path string) (domain.Manifest, ManifestSource, error) {
	file, err := ReadManifestFile(path)
	if err != nil {
		return domain.Manifest{}, "", err
	}
	if file.Exists {
		if len(file.Problems) > 0 {
			return domain.Manifest{}, "", fmt.Errorf("%w (fix %s or rewrite it with `ledgerdb --repo %s repair manifest`)",
				file.Problems[0], ManifestFileName, path)
		}
		return file.Manifest, ManifestSourceFile, nil
	}
	return inferManifest(ctx, path)
}

// inferManifest builds the manifest of a repository without db.yaml.
func inferManifest(ctx context.Context, path string) (domain.Manifest, ManifestSource, error) {
	manifest := domain.Manifest{
		Version:      domain.ManifestVersion,
		Name:         manifestNameFor(path),
		StreamLayout: domain.DefaultStreamLayout,
		HistoryMode:  domain.DefaultHistoryMode,
	}

	format, err := DetectStreamFormat(ctx, path)
	switch {
	case errors.Is(err, git.ErrRepositoryNotExists):
		// Not a repository (yet): the command itself reports that, and
		// commands that need no repository keep working.
		return manifest, ManifestSourceDefault, nil
	case errors.Is(err, ErrFormatAmbiguous):
		return domain.Manifest{}, "", fmt.Errorf(
			"%s is missing in %s and %w; choose the format and write it with "+
				"`ledgerdb --repo %s repair manifest --layout <flat|sharded> --history-mode <append|amend> --force`",
			ManifestFileName, path, err, path)
	case err != nil:
		return domain.Manifest{}, "", fmt.Errorf("detect stream format: %w", err)
	case !format.Found:
		return manifest, ManifestSourceDefault, nil
	}

	manifest.StreamLayout = format.Layout
	manifest.HistoryMode = format.HistoryMode
	return manifest, ManifestSourceDetected, nil
}

func manifestNameFor(path string) string {
	if abs, err := filepath.Abs(path); err == nil {
		path = abs
	}
	return filepath.Base(path)
}

// ReadManifestFile reads db.yaml leniently. A missing file is not an error
// (Exists is false); only I/O failures are.
func ReadManifestFile(path string) (ManifestFile, error) {
	data, err := os.ReadFile(filepath.Join(path, ManifestFileName))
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
func WriteManifestFile(path string, manifest domain.Manifest, replace bool) error {
	target := filepath.Join(path, ManifestFileName)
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
	syncDir(path)
	return nil
}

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

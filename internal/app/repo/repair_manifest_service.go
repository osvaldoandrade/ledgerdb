package repo

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/app/paths"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

var (
	// ErrRepairNeedsForce: the manifest to write contradicts the documents
	// or the existing db.yaml; it is only written when forced.
	ErrRepairNeedsForce = errors.New("manifest repair contradicts the repository")
	// ErrRepairNeedsFormat: the documents mix stream formats, so the layout
	// and history mode must be chosen explicitly.
	ErrRepairNeedsFormat = errors.New("stream format cannot be inferred")
)

// DetectedFormat is the stream format inferred from the documents.
type DetectedFormat struct {
	// Found is false when there is no document to sample.
	Found       bool
	Layout      domain.StreamLayout
	HistoryMode domain.HistoryMode
	// Ref is the sampled reference; Collections how many were sampled.
	Ref         string
	Collections int
	// Ambiguous is set when the documents disagree; Detail says how.
	Ambiguous bool
	Detail    string
}

// ManifestFile is db.yaml as found on disk.
type ManifestFile struct {
	Exists bool
	// Manifest holds the fields that parsed; an unreadable stream_layout or
	// history_mode is left empty.
	Manifest domain.Manifest
	// Problems describes the fields that failed to parse.
	Problems []string
}

// RepairManifestOptions are explicit choices; empty values are inferred.
type RepairManifestOptions struct {
	StreamLayout domain.StreamLayout
	HistoryMode  domain.HistoryMode
	// Force writes the manifest even when it contradicts the documents or
	// the existing db.yaml.
	Force bool
}

// RepairAction says what happened to db.yaml.
type RepairAction string

const (
	RepairCreated   RepairAction = "created"
	RepairUpdated   RepairAction = "updated"
	RepairUnchanged RepairAction = "unchanged"
)

// RepairManifestResult reports the outcome of a repair.
type RepairManifestResult struct {
	Path   string
	Action RepairAction
	// Manifest is what db.yaml declares after the repair.
	Manifest domain.Manifest
	// Previous is the readable content of db.yaml before, when it existed.
	Previous *domain.Manifest
	Detected DetectedFormat
	Warnings []string
}

// RepairManifestService writes db.yaml for repositories that lack it (every
// git clone) or whose db.yaml is damaged or wrong.
type RepairManifestService struct {
	store ManifestRepairStore
}

func NewRepairManifestService(store ManifestRepairStore) *RepairManifestService {
	return &RepairManifestService{store: store}
}

// Repair resolves each of layout and history mode from, in order: the
// explicit option, the format detected from the documents, the existing
// db.yaml, the current default. It refuses (ErrRepairNeedsForce) to write a
// value that contradicts detected documents or a readable db.yaml unless
// opts.Force is set, and requires explicit values (ErrRepairNeedsFormat)
// when the documents mix formats and db.yaml does not settle it.
func (s *RepairManifestService) Repair(ctx context.Context, path string, opts RepairManifestOptions) (RepairManifestResult, error) {
	absPath, err := paths.NormalizeRepoPath(path)
	if err != nil {
		return RepairManifestResult{}, err
	}
	if opts.StreamLayout != "" && !opts.StreamLayout.IsValid() {
		return RepairManifestResult{}, fmt.Errorf("invalid stream layout: %s", opts.StreamLayout)
	}
	if opts.HistoryMode != "" && !opts.HistoryMode.IsValid() {
		return RepairManifestResult{}, fmt.Errorf("invalid history mode: %s", opts.HistoryMode)
	}

	detected, err := s.store.DetectFormat(ctx, absPath)
	if err != nil {
		return RepairManifestResult{}, err
	}
	file, err := s.store.ReadManifestFile(ctx, absPath)
	if err != nil {
		return RepairManifestResult{}, err
	}

	plan := planManifestRepair(absPath, detected, file, opts)
	result := RepairManifestResult{Path: absPath, Detected: detected, Manifest: plan.manifest}
	if file.Exists {
		previous := file.Manifest
		result.Previous = &previous
	}

	if !plan.write {
		result.Action = RepairUnchanged
		result.Manifest = file.Manifest
		result.Warnings = plan.conflicts
		return result, nil
	}
	if len(plan.undecided) > 0 {
		return result, fmt.Errorf("%w: %s; choose the %s explicitly", ErrRepairNeedsFormat, detected.Detail, strings.Join(plan.undecided, " and "))
	}
	if len(plan.conflicts) > 0 && !opts.Force {
		return result, fmt.Errorf("%w: %s", ErrRepairNeedsForce, strings.Join(plan.conflicts, "; "))
	}

	if err := s.store.ReplaceManifest(ctx, absPath, plan.manifest); err != nil {
		return result, err
	}
	result.Action = RepairCreated
	if file.Exists {
		result.Action = RepairUpdated
	}
	result.Warnings = append(plan.conflicts, plan.dropped...)
	return result, nil
}

type manifestRepairPlan struct {
	manifest domain.Manifest
	// write is false when db.yaml already declares exactly this.
	write bool
	// conflicts are contradictions with the documents or db.yaml.
	conflicts []string
	// undecided names fields that fell back to a default although the
	// documents are ambiguous.
	undecided []string
	// dropped describes unreadable db.yaml fields that a rewrite discards.
	dropped []string
}

func planManifestRepair(absPath string, detected DetectedFormat, file ManifestFile, opts RepairManifestOptions) manifestRepairPlan {
	var declared domain.Manifest
	if file.Exists {
		declared = file.Manifest
	}

	plan := manifestRepairPlan{}
	layout := pickFormatValue(string(opts.StreamLayout), detected.Found, string(detected.Layout), string(declared.StreamLayout), string(domain.DefaultStreamLayout))
	mode := pickFormatValue(string(opts.HistoryMode), detected.Found, string(detected.HistoryMode), string(declared.HistoryMode), string(domain.DefaultHistoryMode))

	if detected.Ambiguous {
		if layout.fromDefault {
			plan.undecided = append(plan.undecided, "stream layout")
		}
		if mode.fromDefault {
			plan.undecided = append(plan.undecided, "history mode")
		}
		plan.conflicts = append(plan.conflicts, "the documents mix stream formats ("+detected.Detail+")")
	}
	if detected.Found {
		if layout.value != string(detected.Layout) || mode.value != string(detected.HistoryMode) {
			plan.conflicts = append(plan.conflicts, fmt.Sprintf("%s/%s contradicts the documents on %s (%s/%s)", layout.value, mode.value, detected.Ref, detected.Layout, detected.HistoryMode))
		}
	}
	if (declared.StreamLayout != "" && layout.value != string(declared.StreamLayout)) ||
		(declared.HistoryMode != "" && mode.value != string(declared.HistoryMode)) {
		plan.conflicts = append(plan.conflicts, fmt.Sprintf("%s/%s contradicts db.yaml (%s/%s)", layout.value, mode.value, orUnreadable(declared.StreamLayout), orUnreadable(declared.HistoryMode)))
	}

	plan.write = !file.Exists || len(file.Problems) > 0 ||
		layout.value != string(declared.StreamLayout) || mode.value != string(declared.HistoryMode)
	for _, problem := range file.Problems {
		plan.dropped = append(plan.dropped, "rewrote unreadable db.yaml field: "+problem)
	}

	manifest := domain.Manifest{Name: filepath.Base(absPath)}
	if file.Exists {
		// Keep identity and migration bookkeeping: losing applied_migrations
		// would make `migrate apply` replay migrations.
		manifest = declared
		if strings.TrimSpace(manifest.Name) == "" {
			manifest.Name = filepath.Base(absPath)
		}
	}
	manifest.Version = max(manifest.Version, domain.ManifestVersion)
	manifest.StreamLayout = domain.StreamLayout(layout.value)
	manifest.HistoryMode = domain.HistoryMode(mode.value)
	plan.manifest = manifest
	return plan
}

type formatValue struct {
	value       string
	fromDefault bool
}

func pickFormatValue(explicit string, detectedFound bool, detected, declared, fallback string) formatValue {
	switch {
	case explicit != "":
		return formatValue{value: explicit}
	case detectedFound:
		return formatValue{value: detected}
	case declared != "":
		return formatValue{value: declared}
	default:
		return formatValue{value: fallback, fromDefault: true}
	}
}

func orUnreadable[T ~string](value T) string {
	if value == "" {
		return "unreadable"
	}
	return string(value)
}

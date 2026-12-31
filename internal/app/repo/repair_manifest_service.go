package repo

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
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
	// StreamLayout and HistoryMode, when set, must be valid values.
	StreamLayout domain.StreamLayout
	HistoryMode  domain.HistoryMode
	// Force writes the manifest even when it contradicts the documents or
	// the existing db.yaml.
	Force bool
}

// RepairAction says what happened to db.yaml. The JSON output of `repair
// manifest` prints the values as they are.
type RepairAction string

// The actions of a repair that wrote db.yaml or left it alone.
const (
	RepairCreated   RepairAction = "created"   // there was no db.yaml
	RepairUpdated   RepairAction = "updated"   // db.yaml was rewritten
	RepairUnchanged RepairAction = "unchanged" // db.yaml already said this
)

// RepairManifestResult reports the outcome of a repair.
type RepairManifestResult struct {
	// Path is the repository path the service is bound to, which the driver
	// resolved.
	Path string
	// Action is empty when the repair was refused or the write failed.
	Action RepairAction
	// Manifest is what db.yaml declares after the repair, or would declare
	// after a refused or failed one.
	Manifest domain.Manifest
	// Previous is the readable content of db.yaml before, when it existed.
	Previous *domain.Manifest
	Detected DetectedFormat
	// Warnings are the contradictions accepted (forced, or left in place)
	// followed by the unreadable fields a rewrite dropped.
	Warnings []string
}

// RepairManifestService writes db.yaml for repositories that lack it (every
// git clone) or whose db.yaml is damaged or wrong.
//
// Invariants: repoPath is the repository the service is bound to, which the
// driver resolved; the store is bound to the same path.
// Concurrency: the fields are set by NewRepairManifestService and never
// change, so Repair may run from any goroutine; the store replaces db.yaml
// atomically, so two repairs leave one manifest or the other, never a mix.
type RepairManifestService struct {
	repoPath string
	store    ManifestRepairStore
}

// NewRepairManifestService builds a RepairManifestService bound to the
// repository at repoPath, over store, which must be bound to the same path.
func NewRepairManifestService(repoPath string, store ManifestRepairStore) *RepairManifestService {
	return &RepairManifestService{repoPath: repoPath, store: store}
}

// Repair resolves each of layout and history mode from, in order: the
// explicit option, the format detected from the documents, the existing
// db.yaml, the current default; and writes db.yaml unless it already
// declares exactly that.
//
// Requires: the options' layout and history mode are empty or valid.
// Guarantees: a rewrite keeps the name, creation time and applied migrations
// of db.yaml (losing applied_migrations would make `migrate apply` replay
// migrations) and raises its version to domain.ManifestVersion at least. A
// db.yaml created from nothing is named after the bound directory and has
// no creation time: the service has no clock. A refused or failed repair
// still returns the planned result, without Action, so the caller can show
// what would have been written.
// Errors, in the order they are tested: domain.ErrRepoPathRequired for a
// blank bound path, then an invalid stream layout and an invalid history
// mode (plain texts that name the value, not sentinels: the CLI validates
// its flags first), each before the store is called and with a zero result;
// the store's errors as they are, with a zero result when the repository
// could not be read;
// ErrRepairNeedsFormat when the documents mix formats and a value fell back
// to the default, even when forced; ErrRepairNeedsForce when the manifest
// contradicts the documents or a readable db.yaml and opts.Force is not
// set. A db.yaml that already declares the resolved values is left alone,
// with the contradictions as warnings.
// Concurrency: see RepairManifestService.
//
// Time: O(P), plus the store's reads and write | Space: O(P), where P is the
// number of unreadable fields of db.yaml.
func (s *RepairManifestService) Repair(ctx context.Context, opts RepairManifestOptions) (RepairManifestResult, error) {
	if err := domain.RequireRepoPath(s.repoPath); err != nil {
		return RepairManifestResult{}, err
	}
	if opts.StreamLayout != "" && !opts.StreamLayout.IsValid() {
		return RepairManifestResult{}, fmt.Errorf("invalid stream layout: %s", opts.StreamLayout)
	}
	if opts.HistoryMode != "" && !opts.HistoryMode.IsValid() {
		return RepairManifestResult{}, fmt.Errorf("invalid history mode: %s", opts.HistoryMode)
	}
	detected, err := s.store.DetectFormat(ctx)
	if err != nil {
		return RepairManifestResult{}, err
	}
	file, err := s.store.ReadManifestFile(ctx)
	if err != nil {
		return RepairManifestResult{}, err
	}

	plan := planManifestRepair(s.repoPath, detected, file, opts)
	result := RepairManifestResult{Path: s.repoPath, Detected: detected, Manifest: plan.manifest}
	if file.Exists {
		previous := file.Manifest
		result.Previous = &previous
	}
	if !plan.write {
		result.Action, result.Manifest, result.Warnings = RepairUnchanged, file.Manifest, plan.conflicts
		return result, nil
	}
	if len(plan.undecided) > 0 {
		return result, fmt.Errorf("%w: %s; choose the %s explicitly", ErrRepairNeedsFormat, detected.Detail, strings.Join(plan.undecided, " and "))
	}
	if len(plan.conflicts) > 0 && !opts.Force {
		return result, fmt.Errorf("%w: %s", ErrRepairNeedsForce, strings.Join(plan.conflicts, "; "))
	}
	if err := s.store.ReplaceManifest(ctx, plan.manifest); err != nil {
		return result, err
	}
	result.Action = RepairCreated
	if file.Exists {
		result.Action = RepairUpdated
	}
	result.Warnings = append(plan.conflicts, plan.dropped...)
	return result, nil
}

// manifestRepairPlan is what Repair decided before acting.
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

// planManifestRepair decides the manifest Repair writes to the repository at
// repoPath, whose directory names a manifest that has no name, and what
// stands in its way. A contradiction names the resolved values and those of
// the documents or db.yaml; a field of db.yaml that did not parse reads
// "unreadable", and contradicts nothing.
//
// Concurrency: pure; safe from any goroutine.
//
// Time: O(P) | Space: O(P), with P as in Repair.
func planManifestRepair(repoPath string, detected DetectedFormat, file ManifestFile, opts RepairManifestOptions) manifestRepairPlan {
	var declared domain.Manifest
	if file.Exists {
		declared = file.Manifest
	}
	layout, layoutDefault := pickFormat(opts.StreamLayout, detected.Found, detected.Layout, declared.StreamLayout, domain.DefaultStreamLayout)
	mode, modeDefault := pickFormat(opts.HistoryMode, detected.Found, detected.HistoryMode, declared.HistoryMode, domain.DefaultHistoryMode)

	var plan manifestRepairPlan
	if detected.Ambiguous {
		if layoutDefault {
			plan.undecided = append(plan.undecided, "stream layout")
		}
		if modeDefault {
			plan.undecided = append(plan.undecided, "history mode")
		}
		plan.conflicts = append(plan.conflicts, "the documents mix stream formats ("+detected.Detail+")")
	}
	if detected.Found && (layout != detected.Layout || mode != detected.HistoryMode) {
		plan.conflicts = append(plan.conflicts, fmt.Sprintf("%s/%s contradicts the documents on %s (%s/%s)", layout, mode, detected.Ref, detected.Layout, detected.HistoryMode))
	}
	if (declared.StreamLayout != "" && layout != declared.StreamLayout) || (declared.HistoryMode != "" && mode != declared.HistoryMode) {
		plan.conflicts = append(plan.conflicts, fmt.Sprintf("%s/%s contradicts db.yaml (%s/%s)", layout, mode, orUnreadable(declared.StreamLayout), orUnreadable(declared.HistoryMode)))
	}
	plan.write = !file.Exists || len(file.Problems) > 0 || layout != declared.StreamLayout || mode != declared.HistoryMode
	for _, problem := range file.Problems {
		plan.dropped = append(plan.dropped, "rewrote unreadable db.yaml field: "+problem)
	}

	plan.manifest = declared
	if strings.TrimSpace(plan.manifest.Name) == "" {
		plan.manifest.Name = filepath.Base(repoPath)
	}
	plan.manifest.Version = max(plan.manifest.Version, domain.ManifestVersion)
	plan.manifest.StreamLayout, plan.manifest.HistoryMode = layout, mode
	return plan
}

// pickFormat returns the first source of a format field that has a value, in
// Repair's order of precedence: explicit, then detected when the documents
// were found, then declared, then fallback; fromDefault reports the last
// case.
func pickFormat[T ~string](explicit T, found bool, detected, declared, fallback T) (value T, fromDefault bool) {
	switch {
	case explicit != "":
		return explicit, false
	case found:
		return detected, false
	case declared != "":
		return declared, false
	}
	return fallback, true
}

// orUnreadable prints a db.yaml field that did not parse, which is empty, as
// "unreadable".
func orUnreadable[T ~string](value T) string {
	if value == "" {
		return "unreadable"
	}
	return string(value)
}

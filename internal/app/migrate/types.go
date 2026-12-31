package migrate

import "encoding/json"

// Migration is a single migration file descriptor. Name, the file name
// without ".json", is what the manifest records. No code reads Slug: it
// stays because TestCharDiscoveryOrderAndIgnoredEntries compares whole
// Migration values.
type Migration struct {
	Name     string // e.g. "0001_users"
	Number   int    // the leading digits as a number: 1
	Slug     string // the rest of the name: "users"
	FullPath string // the .json file: the directory List returned, joined with the name
}

// MigrationPayload is the on-disk shape for a migration file. Schema is kept
// as the file holds it, byte for byte; each entry of Indexes is a field
// that becomes a single-field index named after it. Unknown keys are
// ignored.
type MigrationPayload struct {
	Collection string          `json:"collection"`
	Schema     json.RawMessage `json:"schema"`
	Indexes    []string        `json:"indexes,omitempty"`
}

// ApplyOptions controls Apply behaviour.
type ApplyOptions struct {
	Target int  // 0 or negative = apply all pending; else stop after number Target
	DryRun bool // do not mutate state: report the plan in ApplyResult.Pending
}

// ApplyResult summarizes an Apply run. A list with nothing in it is nil, so
// it encodes as null (the CLI prints its own [] instead). Only tests encode
// it and StatusResult by their JSON tags: TestCharApplyRunsEachMigration,
// TestCharApplyPlan and TestCharStatus pin that form.
type ApplyResult struct {
	Applied []string `json:"applied"` // the migrations applied, in order
	Pending []string `json:"pending"` // a dry run's plan; nil otherwise
	DryRun  bool     `json:"dry_run"`
}

// StatusResult summarizes migration status. Neither list is ever nil, so
// both encode as [] when empty.
type StatusResult struct {
	Applied []string `json:"applied"` // the manifest's list, as it is
	Pending []string `json:"pending"` // the migrations on disk it does not name
}

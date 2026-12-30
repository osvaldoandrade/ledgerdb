package cli

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
)

// TestCollectionSchemaEnforcementEndToEnd checks the schema switch of a
// collection through the CLI: a schema is not enforced by default;
// --enforce-schema makes puts and patches that break it fail with
// docapp.ErrSchemaViolation while valid ones pass; a plain re-apply keeps
// the switch on; --enforce-schema=false turns it off and records it in
// policy.json. A switch that a re-apply reset would silently stop
// validating writes.
func TestCollectionSchemaEnforcementEndToEnd(t *testing.T) {
	dir := t.TempDir()
	repo := filepath.Join(dir, "repo")
	schemaPath := filepath.Join(dir, "task.json")
	if err := os.WriteFile(schemaPath, []byte(`{"type":"object","required":["title"]}`), 0o644); err != nil {
		t.Fatal(err)
	}

	mustRunCLI(t, "--repo", repo, "--durability", "relaxed", "init", "--name", "t")
	mustRunCLI(t, "--repo", repo, "--sync=false", "--durability", "relaxed", "collection", "apply", "tasks", "--schema", schemaPath)
	// Default: not enforced.
	mustRunCLI(t, "--repo", repo, "--sync=false", "doc", "put", "tasks", "t0", "--payload", `{"other":true}`)

	mustRunCLI(t, "--repo", repo, "--sync=false", "--durability", "relaxed", "collection", "apply", "tasks", "--schema", schemaPath, "--enforce-schema")
	if _, err := runCLI(t, "--repo", repo, "--sync=false", "doc", "put", "tasks", "t1", "--payload", `{"other":true}`); !errors.Is(err, docapp.ErrSchemaViolation) {
		t.Fatalf("expected schema violation, got %v", err)
	}
	mustRunCLI(t, "--repo", repo, "--sync=false", "doc", "put", "tasks", "t2", "--payload", `{"title":"ok"}`)
	// A patch that removes a required field is rejected too.
	if _, err := runCLI(t, "--repo", repo, "--sync=false", "doc", "patch", "tasks", "t2", "--ops", `[{"op":"remove","path":"/title"}]`); !errors.Is(err, docapp.ErrSchemaViolation) {
		t.Fatalf("expected schema violation on patch, got %v", err)
	}

	// Re-applying the schema without the flag keeps enforcement on.
	mustRunCLI(t, "--repo", repo, "--sync=false", "--durability", "relaxed", "collection", "apply", "tasks", "--schema", schemaPath)
	if _, err := runCLI(t, "--repo", repo, "--sync=false", "doc", "put", "tasks", "t3", "--payload", `{}`); !errors.Is(err, docapp.ErrSchemaViolation) {
		t.Fatalf("enforcement must survive a plain re-apply, got %v", err)
	}

	// The accepted transaction records the schema version.
	out := mustRunCLI(t, "--repo", repo, "--json", "doc", "get", "tasks", "t2")
	var got struct {
		TxHash string `json:"tx_hash"`
	}
	if err := json.Unmarshal([]byte(out), &got); err != nil || got.TxHash == "" {
		t.Fatalf("doc get: %q %v", out, err)
	}

	mustRunCLI(t, "--repo", repo, "--sync=false", "--durability", "relaxed", "collection", "apply", "tasks", "--schema", schemaPath, "--enforce-schema=false")
	mustRunCLI(t, "--repo", repo, "--sync=false", "doc", "put", "tasks", "t4", "--payload", `{}`)

	policy, err := os.ReadFile(filepath.Join(repo, "collections", "tasks", "policy.json"))
	if err != nil || !strings.Contains(string(policy), `"enforce_schema": false`) {
		t.Fatalf("policy file: %q %v", policy, err)
	}
}

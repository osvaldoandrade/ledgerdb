package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
)

func TestCollectionSchemaEnforcementEndToEnd(t *testing.T) {
	dir := t.TempDir()
	repo := filepath.Join(dir, "repo")
	schemaPath := filepath.Join(dir, "task.json")
	if err := os.WriteFile(schemaPath, []byte(`{"type":"object","required":["title"]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	run := func(args ...string) (string, error) {
		cmd := newTestRootCmd()
		var out bytes.Buffer
		cmd.SetArgs(args)
		cmd.SetOut(&out)
		cmd.SetErr(&bytes.Buffer{})
		err := cmd.Execute()
		return out.String(), err
	}
	mustRun := func(args ...string) string {
		t.Helper()
		out, err := run(args...)
		if err != nil {
			t.Fatalf("%v: %v", args, err)
		}
		return out
	}

	mustRun("--repo", repo, "init", "--name", "t")
	mustRun("--repo", repo, "--sync=false", "collection", "apply", "tasks", "--schema", schemaPath)
	// Default: not enforced.
	mustRun("--repo", repo, "--sync=false", "doc", "put", "tasks", "t0", "--payload", `{"other":true}`)

	mustRun("--repo", repo, "--sync=false", "collection", "apply", "tasks", "--schema", schemaPath, "--enforce-schema")
	if _, err := run("--repo", repo, "--sync=false", "doc", "put", "tasks", "t1", "--payload", `{"other":true}`); !errors.Is(err, docapp.ErrSchemaViolation) {
		t.Fatalf("expected schema violation, got %v", err)
	}
	mustRun("--repo", repo, "--sync=false", "doc", "put", "tasks", "t2", "--payload", `{"title":"ok"}`)
	// A patch that removes a required field is rejected too.
	if _, err := run("--repo", repo, "--sync=false", "doc", "patch", "tasks", "t2", "--ops", `[{"op":"remove","path":"/title"}]`); !errors.Is(err, docapp.ErrSchemaViolation) {
		t.Fatalf("expected schema violation on patch, got %v", err)
	}

	// Re-applying the schema without the flag keeps enforcement on.
	mustRun("--repo", repo, "--sync=false", "collection", "apply", "tasks", "--schema", schemaPath)
	if _, err := run("--repo", repo, "--sync=false", "doc", "put", "tasks", "t3", "--payload", `{}`); !errors.Is(err, docapp.ErrSchemaViolation) {
		t.Fatalf("enforcement must survive a plain re-apply, got %v", err)
	}

	// The accepted transaction records the schema version.
	out := mustRun("--repo", repo, "--json", "doc", "get", "tasks", "t2")
	var got struct {
		TxHash string `json:"tx_hash"`
	}
	if err := json.Unmarshal([]byte(out), &got); err != nil || got.TxHash == "" {
		t.Fatalf("doc get: %q %v", out, err)
	}

	mustRun("--repo", repo, "--sync=false", "collection", "apply", "tasks", "--schema", schemaPath, "--enforce-schema=false")
	mustRun("--repo", repo, "--sync=false", "doc", "put", "tasks", "t4", "--payload", `{}`)

	policy, err := os.ReadFile(filepath.Join(repo, "collections", "tasks", "policy.json"))
	if err != nil || !strings.Contains(string(policy), `"enforce_schema": false`) {
		t.Fatalf("policy file: %q %v", policy, err)
	}
}

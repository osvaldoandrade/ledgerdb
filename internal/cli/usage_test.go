package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestUsageErrorsAreValidationErrors runs each kind of invocation mistake
// through the real command tree. SDK-CLI-Reference documents them as
// validation errors (exit 2), and with --json they must come out as JSON
// wherever --json appears: cobra can stop before it reaches the flag.
func TestUsageErrorsAreValidationErrors(t *testing.T) {
	repo := cliInitRepoForTest(t)
	cases := []struct {
		name string
		args []string
		want string
		// jsonFirstOnly skips the trailing --json variant, for a case where
		// the trailing --json would become a flag value.
		jsonFirstOnly bool
	}{
		{name: "unknown command", args: []string{"nosuchcmd"}, want: `unknown command "nosuchcmd" for "ledgerdb"`},
		{name: "argument to a command without arguments", args: []string{"doctor", "extra"}, want: `unknown command "extra" for "ledgerdb doctor"`},
		{name: "unknown flag", args: []string{"doc", "put", "tasks", "t1", "--bogus", "x"}, want: "unknown flag: --bogus"},
		{name: "flag without its value", args: []string{"doc", "put", "tasks", "t1", "--payload"}, want: "flag needs an argument: --payload", jsonFirstOnly: true},
		{name: "flag value that does not parse", args: []string{"doc", "log", "tasks", "t1", "--limit", "abc"}, want: `invalid argument "abc" for "--limit" flag`},
		{name: "too few arguments", args: []string{"doc", "put", "tasks"}, want: "accepts 2 arg(s), received 1"},
		{name: "too many arguments", args: []string{"doc", "get", "tasks", "t1", "extra"}, want: "accepts 2 arg(s), received 3"},
		{name: "arguments out of range", args: []string{"clone", "a", "b", "c"}, want: "accepts between 1 and 2 arg(s), received 3"},
		{name: "required flag", args: []string{"index", "sync"}, want: `required flag(s) "db" not set`},
		{name: "flags required together", args: []string{"backup", "-o", filepath.Join(t.TempDir(), "backup.tar"), "--include-sidecar"}, want: "are set they must all be set"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			variants := [][]string{append([]string{"--repo", repo, "--json"}, tc.args...)}
			if !tc.jsonFirstOnly {
				variants = append(variants, append(append([]string{"--repo", repo}, tc.args...), "--json"))
			}
			for _, args := range variants {
				code, stdout, stderr := cliInvokeForTest(t, args...)
				if code != ExitInvalid || stdout != "" {
					t.Fatalf("%q: exit %d, stdout %q, stderr %q; want exit %d", args, code, stdout, stderr, ExitInvalid)
				}
				kind, msg := cliDecodeErrorForTest(t, stderr)
				if kind != string(KindValidation) || !strings.Contains(msg, tc.want) {
					t.Fatalf("%q: got %s %q, want a validation error containing %q", args, kind, msg, tc.want)
				}
			}
		})
	}
}

// TestInvalidDocumentInputIsAValidationError covers payloads and patches the
// caller got wrong: they exit 2, not 1, and leave the document unchanged.
func TestInvalidDocumentInputIsAValidationError(t *testing.T) {
	repo := cliInitRepoForTest(t)
	cliPutDocForTest(t, repo, "tasks", "t1", `{"status":"todo"}`)
	cases := []struct {
		name string
		args []string
		want string
	}{
		{name: "payload is not JSON", args: []string{"doc", "put", "tasks", "t2", "--payload", "{bad"}, want: "invalid JSON: "},
		{name: "patch is not JSON", args: []string{"doc", "patch", "tasks", "t1", "--ops", `[{"op":`}, want: "invalid JSON: "},
		{name: "patch is not an array", args: []string{"doc", "patch", "tasks", "t1", "--ops", `{"op":"replace"}`}, want: "invalid patch: "},
		{name: "patch path does not exist", args: []string{"doc", "patch", "tasks", "t1", "--ops", `[{"op":"replace","path":"/missing","value":1}]`}, want: "invalid patch: "},
		{name: "patch test fails", args: []string{"doc", "patch", "tasks", "t1", "--ops", `[{"op":"test","path":"/status","value":"done"}]`}, want: "invalid patch: "},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			args := append([]string{"--repo", repo, "--json", "--sync=false"}, tc.args...)
			code, stdout, stderr := cliInvokeForTest(t, args...)
			if code != ExitInvalid || stdout != "" {
				t.Fatalf("exit %d, stdout %q, stderr %q; want exit %d", code, stdout, stderr, ExitInvalid)
			}
			kind, msg := cliDecodeErrorForTest(t, stderr)
			if kind != string(KindValidation) || !strings.HasPrefix(msg, tc.want) {
				t.Fatalf("got %s %q, want a validation error starting with %q", kind, msg, tc.want)
			}
		})
	}
	code, stdout, stderr := cliInvokeForTest(t, "--repo", repo, "doc", "get", "tasks", "t1")
	if code != 0 || strings.TrimSpace(stdout) != `{"status":"todo"}` {
		t.Fatalf("document changed: exit %d, %q %q", code, stdout, stderr)
	}
}

// TestMigrateStatusErrorsHonourJSON: migrate status used to declare its own
// --json, which took the flag away from the root command, so its errors
// came out as text.
func TestMigrateStatusErrorsHonourJSON(t *testing.T) {
	repo := cliInitRepoForTest(t)
	writeMigrationFileForTest(t, repo, "bad-name.json", `[]`)
	code, stdout, stderr := cliInvokeForTest(t, "--repo", repo, "migrate", "status", "--json")
	if code != ExitInvalid || stdout != "" {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, stdout, stderr)
	}
	if kind, msg := cliDecodeErrorForTest(t, stderr); kind != string(KindValidation) || !strings.Contains(msg, "bad-name.json") {
		t.Fatalf("got %s %q", kind, msg)
	}
}

func TestArgsRequestJSON(t *testing.T) {
	cases := map[string]struct {
		args []string
		want bool
	}{
		"absent":           {args: []string{"doc", "get", "a", "b"}, want: false},
		"flag":             {args: []string{"nosuchcmd", "--json"}, want: true},
		"explicit true":    {args: []string{"--json=true", "nosuchcmd"}, want: true},
		"last one wins":    {args: []string{"--json", "nosuchcmd", "--json=false"}, want: false},
		"after terminator": {args: []string{"nosuchcmd", "--", "--json"}, want: false},
		"unparsable value": {args: []string{"--json=maybe"}, want: false},
	}
	for name, tc := range cases {
		if got := argsRequestJSON(tc.args); got != tc.want {
			t.Errorf("%s: argsRequestJSON(%q) = %v, want %v", name, tc.args, got, tc.want)
		}
	}
}

func writeMigrationFileForTest(t *testing.T, repo, name, content string) {
	t.Helper()
	dir := filepath.Join(repo, "migrations")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir migrations: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
		t.Fatalf("write migration: %v", err)
	}
}

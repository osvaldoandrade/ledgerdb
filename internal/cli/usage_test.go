package cli

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/spf13/cobra"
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
		{name: "argument an older command ignored", args: []string{"status", "extra"}, want: `unknown command "extra" for "ledgerdb status"`},
		{name: "unknown subcommand", args: []string{"doc", "nosuchcmd"}, want: `unknown command "nosuchcmd" for "ledgerdb doc"`},
		{name: "mistyped subcommand", args: []string{"index", "snyc"}, want: "unknown command \"snyc\" for \"ledgerdb index\"\n\nDid you mean this?\n\tsync\n"},
		{name: "unknown flag", args: []string{"doc", "put", "tasks", "t1", "--bogus", "x"}, want: "unknown flag: --bogus"},
		{name: "flag without its value", args: []string{"doc", "put", "tasks", "t1", "--payload"}, want: "flag needs an argument: --payload", jsonFirstOnly: true},
		{name: "flag value that does not parse", args: []string{"doc", "log", "tasks", "t1", "--limit", "abc"}, want: `invalid argument "abc" for "--limit" flag`},
		{name: "too few arguments", args: []string{"doc", "put", "tasks"}, want: "accepts 2 arg(s), received 1"},
		{name: "too many arguments", args: []string{"doc", "get", "tasks", "t1", "extra"}, want: "accepts 2 arg(s), received 3"},
		{name: "arguments out of range", args: []string{"clone", "a", "b", "c"}, want: "accepts between 1 and 2 arg(s), received 3"},
		{name: "required flag", args: []string{"index", "sync"}, want: `required flag(s) "db" not set`},
		{name: "payload missing", args: []string{"doc", "put", "tasks", "t1"}, want: "payload is required (use --payload or --file)"},
		{name: "empty payload", args: []string{"doc", "put", "tasks", "t1", "--payload", ""}, want: "payload is required (use --payload or --file)"},
		{name: "payload given twice", args: []string{"doc", "put", "tasks", "t1", "--payload", "{}", "--file", "doc.json"}, want: "use either --payload or --file, not both"},
		{name: "patch missing", args: []string{"doc", "patch", "tasks", "t1"}, want: "ops is required (use --ops or --file)"},
		{name: "unknown log level", args: []string{"--log-level", "bogus", "status"}, want: `invalid log level "bogus"`},
		{name: "unknown log format", args: []string{"--log-format", "bogus", "status"}, want: `invalid log format "bogus"`},
		{name: "unknown log level, command without manifest", args: []string{"--log-level", "bogus", "doctor"}, want: `invalid log level "bogus"`},
		{name: "unknown log level, repair", args: []string{"--log-level", "bogus", "repair", "manifest"}, want: `invalid log level "bogus"`},
		{name: "unknown layout", args: []string{"init", "--name", "t", "--layout", "bogus"}, want: "invalid stream layout: bogus"},
		{name: "unknown history mode", args: []string{"init", "--name", "t", "--history-mode", "bogus"}, want: "invalid history mode: bogus"},
		{name: "unknown index mode", args: []string{"index", "sync", "--db", filepath.Join(t.TempDir(), "index.db"), "--mode", "bogus"}, want: "invalid index mode: bogus"},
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

// TestGCRejectsAPruneGitCannotRead: only git gc read --prune, after gc had
// waited for the repository lock, so a mistyped value was an internal error.
func TestGCRejectsAPruneGitCannotRead(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
	repo := cliInitRepoForTest(t)
	code, stdout, stderr := cliInvokeForTest(t, "--repo", repo, "--json", "maintenance", "gc", "--prune", "bogus")
	if code != ExitInvalid || stdout != "" {
		t.Fatalf("exit %d, stdout %q, stderr %q; want exit %d", code, stdout, stderr, ExitInvalid)
	}
	if kind, msg := cliDecodeErrorForTest(t, stderr); kind != string(KindValidation) || !strings.Contains(msg, `invalid prune expiry "bogus"`) {
		t.Fatalf("got %s %q, want a validation error naming the value", kind, msg)
	}
}

// TestEveryCommandChecksItsArguments: cobra accepts any argument of a command
// whose Args is nil, and the command then ignores it. `ledgerdb init ./data`
// initialized the directory of --repo, and `ledgerdb doc gte` printed the
// help of doc and exited 0. A command that takes no arguments, or only
// groups subcommands, must reject one as a usage error, but accept an empty
// one, which shells pass for an empty array; a command with arguments in its
// Use line checks their number itself.
func TestEveryCommandChecksItsArguments(t *testing.T) {
	var walk func(cmd *cobra.Command)
	walk = func(cmd *cobra.Command) {
		for _, sub := range cmd.Commands() {
			walk(sub)
		}
		if !cmd.HasParent() {
			return // cobra reports an unknown command of the root itself
		}
		if cmd.Args == nil {
			t.Errorf("%s: Args is nil, so an argument would be accepted and ignored", cmd.CommandPath())
			return
		}
		if strings.ContainsAny(cmd.Use, "<[") {
			return
		}
		want := fmt.Sprintf("unknown command %q for %q", "nosuchcmd", cmd.CommandPath())
		for _, args := range [][]string{{"nosuchcmd"}, {"", "nosuchcmd"}} {
			err := cmd.ValidateArgs(args)
			if err == nil || !strings.HasPrefix(err.Error(), want) || !isUsageError(err) {
				t.Errorf("%s %q: got %v, want a usage error starting with %q", cmd.CommandPath(), args, err, want)
			}
		}
		if err := cmd.ValidateArgs([]string{""}); err != nil {
			t.Errorf("%s with an empty argument: %v", cmd.CommandPath(), err)
		}
	}
	walk(newTestRootCmd())
}

// TestStrayArgumentRunsNothing: the command fails before it runs, so init
// creates no repository, neither at --repo nor at the argument.
func TestStrayArgumentRunsNothing(t *testing.T) {
	dir := t.TempDir()
	repo, stray := filepath.Join(dir, "repo"), filepath.Join(dir, "data")
	code, stdout, stderr := cliInvokeForTest(t, "--repo", repo, "init", stray, "--name", "test")
	want := fmt.Sprintf("unknown command %q for %q", stray, "ledgerdb init")
	if code != ExitInvalid || stdout != "" || !strings.Contains(stderr, want) {
		t.Fatalf("exit %d, stdout %q, stderr %q; want exit %d and %q", code, stdout, stderr, ExitInvalid, want)
	}
	for _, path := range []string{repo, stray} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("%s exists (err %v): init ran", path, err)
		}
	}
}

// TestEmptyArgumentIsAccepted: bash 3.2 under set -u turns an empty array into
// one empty argument with "${flags[@]:-}", and scripts written for it, this
// repository's tests/test-ledgerdb.sh among them, pass one to init. The
// commands ignored it before they checked their arguments, and still do.
func TestEmptyArgumentIsAccepted(t *testing.T) {
	repo := filepath.Join(t.TempDir(), "repo")
	if code, _, stderr := cliInvokeForTest(t, "--repo", repo, "init", "--name", "test", ""); code != 0 {
		t.Fatalf("init with an empty argument: exit %d, %s", code, stderr)
	}
	if code, _, stderr := cliInvokeForTest(t, "--repo", repo, "status", ""); code != 0 {
		t.Fatalf("status with an empty argument: exit %d, %s", code, stderr)
	}
	if code, stdout, stderr := cliInvokeForTest(t, "--repo", repo, "doc", ""); code != 0 || !strings.Contains(stdout, "\n  ledgerdb doc [command]\n") {
		t.Fatalf("doc with an empty argument: exit %d, stdout %q, stderr %q; want its help", code, stdout, stderr)
	}
}

// TestCommandGroupsPrintTheirHelp: without arguments, a command that only
// groups subcommands still prints its help and exits 0.
func TestCommandGroupsPrintTheirHelp(t *testing.T) {
	repo := cliInitRepoForTest(t)
	groups := 0
	for _, cmd := range newTestRootCmd().Commands() {
		if cmd.Args == nil || reflect.ValueOf(cmd.Args).Pointer() != reflect.ValueOf(groupArgs).Pointer() {
			continue
		}
		groups++
		code, stdout, stderr := cliInvokeForTest(t, "--repo", repo, cmd.Name())
		if code != 0 || stderr != "" || !strings.Contains(stdout, "\n  ledgerdb "+cmd.Name()+" [command]\n") {
			t.Errorf("%s: exit %d, stdout %q, stderr %q; want its help and exit 0", cmd.Name(), code, stdout, stderr)
		}
	}
	if groups < 10 {
		t.Fatalf("found %d command groups, want at least 10", groups)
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

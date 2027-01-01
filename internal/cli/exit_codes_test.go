package cli

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// damageTransactions commits to refs/heads/main of repo a tree where every
// transaction file holds content in place of its transaction, and where the
// state tree is gone when dropState is set, so that reads go through the
// streams.
//
// Requires: git on PATH, and a repository whose main has a commit.
//
// Time: O(n) | Space: O(n), where n is the number of files of main, plus the
// start of seven git processes.
func damageTransactions(t *testing.T, repo, content string, dropState bool) {
	t.Helper()
	index := filepath.Join(t.TempDir(), "index")
	git := func(stdin string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", repo}, args...)...)
		cmd.Env = append(os.Environ(), "GIT_INDEX_FILE="+index,
			"GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.com",
			"GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.com")
		cmd.Stdin = strings.NewReader(stdin)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	git("", "read-tree", "refs/heads/main")
	blob := git(content, "hash-object", "-w", "--stdin")
	var changes strings.Builder // the input of update-index --index-info
	damaged := false
	for _, name := range strings.Split(git("", "ls-files"), "\n") {
		switch {
		case dropState && strings.HasPrefix(name, "state/"):
			changes.WriteString("0 " + strings.Repeat("0", 40) + "\t" + name + "\n")
		case strings.HasSuffix(name, ".txpb"):
			changes.WriteString("100644 " + blob + "\t" + name + "\n")
			damaged = true
		}
	}
	if !damaged {
		t.Fatal("main holds no transaction file to damage")
	}
	git(changes.String(), "update-index", "--index-info")
	commit := git("", "commit-tree", git("", "write-tree"), "-p", "refs/heads/main", "-m", "damage")
	git("", "update-ref", "refs/heads/main", commit)
}

// TestDamagedStreamsExitAsConflicts checks that a command that meets a
// damaged stream exits 4, a conflict that is not retryable, as the CLI
// reference documents for an inconsistent repository, whichever command
// meets it: bytes that do not decode, and a transaction that decodes and is
// not valid (empty of everything but its operation), whose domain error
// would otherwise read as a mistake of the caller. Before v1.0.0 they
// exited 1 or 2.
func TestDamagedStreamsExitAsConflicts(t *testing.T) {
	testutil.RequireGitOnPath(t)
	for _, damage := range []struct {
		name, content string
		commands      [][]string
	}{
		{"bytes that do not decode", "\xff\xff\xff", [][]string{
			{"doc", "get", "tasks", "t1"},
			{"doc", "log", "tasks", "t1"},
			{"doc", "patch", "tasks", "t1", "--ops", `[{"op":"add","path":"/b","value":1}]`},
			{"index", "sync", "--mode", "history", "--fetch=false"},
		}},
		{"a transaction without an id", "\x28\x01", [][]string{
			{"index", "sync", "--mode", "history", "--fetch=false"},
		}},
	} {
		t.Run(damage.name, func(t *testing.T) {
			repo := filepath.Join(t.TempDir(), "repo")
			for _, args := range [][]string{
				{"init", "--name", "t"},
				{"doc", "put", "tasks", "t1", "--payload", `{"a":1}`},
			} {
				if _, err := runCLI(t, append([]string{"--repo", repo, "--sync=false", "--durability", "relaxed"}, args...)...); err != nil {
					t.Fatalf("%v: %v", args, err)
				}
			}
			damageTransactions(t, repo, damage.content, true)
			for _, args := range damage.commands {
				if args[0] == "index" {
					args = append(args, "--db", filepath.Join(t.TempDir(), "index.db"))
				}
				_, err := runCLI(t, append([]string{"--repo", repo, "--sync=false"}, args...)...)
				if got := NormalizeError(err); got.Code != ExitConflict || got.Kind != KindConflict || got.Retryable {
					t.Errorf("%v: exit %d, kind %q, retryable %t (%v); want %d, conflict, not retryable", args, got.Code, got.Kind, got.Retryable, err, ExitConflict)
				}
			}
		})
	}
}

// TestInvalidIndexesAreTheCallersMistake checks that an --indexes value that
// is not one is a validation error (exit 2), whether it does not parse or
// declares an index without a field, and that nothing is stored.
func TestInvalidIndexesAreTheCallersMistake(t *testing.T) {
	dir := t.TempDir()
	repo := filepath.Join(dir, "repo")
	schema := charWriteFile(t, filepath.Join(dir, "schema.json"), `{"type":"object"}`)
	if _, err := runCLI(t, "--repo", repo, "--durability", "relaxed", "init", "--name", "t"); err != nil {
		t.Fatalf("init: %v", err)
	}
	for _, value := range []string{`[{bad`, `{"name":"a","fields":["a"]}`, `[""]`, `[{"name":"a"}]`, `[null]`} {
		_, err := runCLI(t, "--repo", repo, "--sync=false", "collection", "apply", "tasks", "--schema", schema, "--indexes", value)
		if got := NormalizeError(err); got.Code != ExitInvalid || got.Kind != KindValidation {
			t.Errorf("--indexes %s: exit %d, kind %q (%v); want %d, validation", value, got.Code, got.Kind, err, ExitInvalid)
		}
	}
	if _, err := os.Stat(filepath.Join(repo, "collections", "tasks")); !os.IsNotExist(err) {
		t.Errorf("a refused apply left its collection behind: %v", err)
	}
}

// TestReplScriptExitsAsItsFirstFailedLine checks the exit code of `repl
// --script`: that of the first line that failed, 0 when none did, a line
// that does not split included; the lines after a failure still run, and
// nothing is printed for the exit code itself.
func TestReplScriptExitsAsItsFirstFailedLine(t *testing.T) {
	dir := t.TempDir()
	repo := filepath.Join(dir, "repo")
	if _, err := runCLI(t, "--repo", repo, "--durability", "relaxed", "init", "--name", "t"); err != nil {
		t.Fatalf("init: %v", err)
	}
	const version = "version\n"
	for _, tc := range []struct {
		name, script string
		code         int
	}{
		{"no line fails", version + "\n" + version, 0},
		{"the first failure decides", "doc get tasks missing\nnosuchcmd\n" + version, ExitNotFound},
		{"a line that does not split", "doc get 'open\ndoc get tasks missing\n" + version, ExitInvalid},
		{"a failure before exit", "nosuchcmd\n" + version + "exit\n", ExitInvalid},
	} {
		script := charWriteFile(t, filepath.Join(dir, "script"), tc.script)
		code, stdout, stderr := cliInvokeForTest(t, "--repo", repo, "--json", "repl", "--script", script)
		if code != tc.code {
			t.Errorf("%s: exit %d, want %d; stderr %s", tc.name, code, tc.code, stderr)
		}
		if !json.Valid([]byte(strings.SplitAfter(stdout, "}\n")[0])) {
			t.Errorf("%s: the line after the failure did not run: stdout %q", tc.name, stdout)
		}
	}
}

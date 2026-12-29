package cli

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
)

// TestCharacterizationErrorRendering pins how a failed command reports its
// error: the exit code of each kind (1 internal, 2 validation, 3 not_found, 4
// conflict), the exact line on stderr in text mode, and the exact JSON object
// on stderr with --json. stdout stays empty in every case.
//
// Each case runs twice, without and with --json. The errors come from
// different layers: cobra (arguments and flags), the CLI itself, the use
// cases and the git adapter. NormalizeError classifies them by the
// sentinels of the domain, the use cases and the CLI (errorClasses), and an
// adapter wraps its errors so that they match a domain sentinel: a sentinel
// that loses its class, or an adapter error that stops matching its domain
// error, changes an exit code or a kind here.
func TestCharacterizationErrorRendering(t *testing.T) {
	charIsolate(t)
	work := t.TempDir()
	repo := filepath.Join(work, "ledger")
	empty := filepath.Join(work, "empty")
	if err := os.MkdirAll(empty, 0o755); err != nil {
		t.Fatal(err)
	}
	db := filepath.Join(work, "index.db")

	tr := newCharTranscript(t, "errors")
	tr.scrub.path("<repo>", repo)
	tr.scrub.path("<empty>", empty)
	tr.scrub.path("<db>", db)
	// An object name no repository has: shown as it is given.
	noBlob := strings.Repeat("0", 40)
	tr.scrub.keep(noBlob)
	tr.setup("--repo", repo, "init", "--name", "demo")
	tr.setup("--repo", repo, "doc", "put", "tasks", "t1", "--payload", `{"title": "one"}`)
	tr.setup("--repo", repo, "doc", "put", "tasks", "gone", "--payload", `{"title": "gone"}`)
	tr.setup("--repo", repo, "doc", "delete", "tasks", "gone")

	cases := []struct {
		title string
		code  int
		args  []string
	}{
		// internal (exit 1): the repository or the environment is at fault.
		{"internal: a directory that is not a repository", ExitInternal, []string{"--repo", empty, "status"}},
		{"internal: a ref that does not exist", ExitInternal, []string{"--repo", repo, "diff", "main", "nope"}},

		// validation (exit 2): the caller's mistake, reported by a use case...
		{"validation: a collection name with a slash", ExitInvalid, []string{"--repo", repo, "doc", "get", "bad/name", "t1"}},
		{"validation: a hash that is not one", ExitInvalid, []string{"--repo", repo, "inspect", "blob", "zzz"}},
		{"validation: doc revert without a transaction", ExitInvalid, []string{"--repo", repo, "doc", "revert", "tasks", "t1"}},
		{"validation: a payload that is not JSON", ExitInvalid, []string{"--repo", repo, "doc", "put", "tasks", "t2", "--payload", "{bad"}},
		{"validation: a negative diff limit", ExitInvalid, []string{"--repo", repo, "diff", "main", "main", "--limit", "-1"}},
		{"validation: a durability that does not exist", ExitInvalid, []string{"--repo", repo, "--durability", "bogus", "doc", "put", "tasks", "t2", "--payload", "{}"}},
		{"validation: an empty --repo for init", ExitInvalid, []string{"--repo", "", "init"}},
		// ...by the command itself...
		{"validation: no payload", ExitInvalid, []string{"--repo", repo, "doc", "put", "tasks", "t2"}},
		{"validation: flags that exclude each other", ExitInvalid, []string{"--repo", repo, "integrity", "verify", "--incremental", "--since", "main"}},
		{"validation: a batch size of zero documents", ExitInvalid, []string{"--repo", repo, "index", "sync", "--db", db, "--batch-docs", "0"}},
		{"validation: serve without --stdio", ExitInvalid, []string{"--repo", repo, "serve"}},
		{"validation: serve with an idle time of zero", ExitInvalid, []string{"--repo", repo, "serve", "--stdio", "--maintenance-idle", "0"}},
		{"validation: serve with a threshold of zero", ExitInvalid, []string{"--repo", repo, "serve", "--stdio", "--maintenance-loose-threshold", "0"}},
		{"validation: index watch without an interval", ExitInvalid, []string{"--repo", repo, "index", "watch", "--db", db, "--interval", "0"}},
		{"validation: index watch with a negative jitter", ExitInvalid, []string{"--repo", repo, "index", "watch", "--db", db, "--jitter", "-1s"}},
		{"validation: index watch with a negative error budget", ExitInvalid, []string{"--repo", repo, "index", "watch", "--db", db, "--exit-after-errors", "-1"}},
		{"validation: maintenance snapshot with a threshold of zero", ExitInvalid, []string{"--repo", repo, "maintenance", "snapshot", "--threshold", "0"}},
		{"validation: maintenance snapshot with a negative maximum", ExitInvalid, []string{"--repo", repo, "maintenance", "snapshot", "--max", "-1"}},
		{"validation: integrity verify with negative workers", ExitInvalid, []string{"--repo", repo, "integrity", "verify", "--workers", "-1"}},
		{"validation: integrity verify since a commit that does not exist", ExitInvalid, []string{"--repo", repo, "integrity", "verify", "--since", noBlob}},
		{"validation: clone without a URL", ExitInvalid, []string{"clone"}},
		{"validation: query explain without SQL", ExitInvalid, []string{"--repo", repo, "query", "explain", "--db", db, " "}},
		{"validation: a log level that does not exist", ExitInvalid, []string{"--repo", repo, "--log-level", "loud", "status"}},
		// ...or by cobra, before the command runs.
		{"validation: a command that does not exist", ExitInvalid, []string{"--repo", repo, "nosuchcmd"}},
		{"validation: a mistyped command", ExitInvalid, []string{"--repo", repo, "stat"}},
		{"validation: a mistyped subcommand", ExitInvalid, []string{"--repo", repo, "doc", "gte", "tasks", "t1"}},
		{"validation: an argument to a command that takes none", ExitInvalid, []string{"--repo", repo, "status", "extra"}},
		{"validation: too few arguments", ExitInvalid, []string{"--repo", repo, "doc", "get", "tasks"}},
		{"validation: a flag that does not exist", ExitInvalid, []string{"--repo", repo, "doc", "get", "tasks", "t1", "--bogus"}},
		{"validation: a flag value that does not parse", ExitInvalid, []string{"--repo", repo, "doc", "log", "tasks", "t1", "--limit", "abc"}},
		{"validation: a required flag that is missing", ExitInvalid, []string{"--repo", repo, "index", "sync"}},
		{"validation: flags that must be set together", ExitInvalid, []string{"--repo", repo, "backup", "--include-sidecar"}},

		// not_found (exit 3).
		{"not_found: a document that never existed", ExitNotFound, []string{"--repo", repo, "doc", "get", "tasks", "missing"}},
		{"not_found: a deleted document", ExitNotFound, []string{"--repo", repo, "doc", "get", "tasks", "gone"}},
		{"not_found: a transaction that is not in the log", ExitNotFound, []string{"--repo", repo, "doc", "revert", "tasks", "t1", "--tx-id", "no-such-tx"}},
		{"not_found: a blob that does not exist", ExitNotFound, []string{"--repo", repo, "inspect", "blob", noBlob}},

		// conflict (exit 4), not retryable and without details. The retryable
		// one is in TestCharacterizationBusyRepository and the one with
		// details in TestCharacterizationRemoteScenario.
		{"conflict: a repair that contradicts the documents", ExitConflict, []string{"--repo", repo, "repair", "manifest", "--layout", "flat"}},

		// Pinned as is: each of the following is the caller's mistake, and is
		// reported as an internal error (exit 1) because its error has no
		// entry in the table of NormalizeError.
		{"internal, pinned as is: a batch size of zero commits", ExitInternal, []string{"--repo", repo, "index", "sync", "--db", db, "--batch-commits", "0"}},
		{"internal, pinned as is: a cursor that is not one", ExitInternal, []string{"--repo", repo, "doc", "log", "tasks", "t1", "--cursor", "e30"}},
		{"internal, pinned as is: --indexes that is not JSON", ExitInternal, []string{"--repo", repo, "collection", "apply", "tasks", "--schema", "schema.json", "--indexes", "[{bad"}},
		{"internal, pinned as is: init of a repository that exists", ExitInternal, []string{"--repo", repo, "init"}},
		{"internal, pinned as is: a metrics address that is not loopback", ExitInternal, []string{"--repo", repo, "index", "watch", "--db", db, "--once", "--fetch=false", "--metrics-addr", "0.0.0.0:0"}},
		// Pinned as is: the same empty --repo that init rejects as invalid is
		// an internal error for a command that loads the manifest first.
		{"internal, pinned as is: an empty --repo for status", ExitInternal, []string{"--repo", "", "status"}},
	}
	for _, tc := range cases {
		text := tr.fails(tc.title, tc.code, tc.args...)
		jsonArgs := append([]string{"--json"}, tc.args...)
		asJSON := tr.fails(tc.title+", --json", tc.code, jsonArgs...)
		for _, res := range []charResult{text, asJSON} {
			if res.Stdout != "" {
				t.Errorf("%s: a failed command wrote to stdout: %q", tc.title, res.Stdout)
			}
		}
	}
	tr.finish()
}

// TestCharacterizationDamagedManifest pins which commands run when the db.yaml
// of --repo cannot be parsed. The pre-run of the root (preRun) loads the
// manifest before every command but those that declare a pre-run of their
// own: init, clone and restore, which create a repository; doctor,
// maintenance run, repair and serve, which must run on one whose manifest
// may be damaged; version and backup verify, which need none.
//
// Pinned as is: commands that never read a repository (help, completion,
// schema scaffold, query explain, the help a command group prints) are not on
// that list, and fail in a directory that holds a damaged db.yaml, since
// --repo defaults to the current directory. A command that loses its own
// pre-run, or gains one, changes this list.
func TestCharacterizationDamagedManifest(t *testing.T) {
	charIsolate(t)
	dir := t.TempDir()
	charWriteFile(t, filepath.Join(dir, "db.yaml"), "version: nope\n")
	t.Chdir(dir)

	tr := newCharTranscript(t, "damaged_manifest")
	tr.scrub.path("<dir>", dir)
	// The message quotes --repo as it was given.
	tr.fails("status", ExitInternal, "--repo", dir, "status")
	tr.fails("status, --json", ExitInternal, "--repo", dir, "--json", "status")
	// The same error for commands that do not read the repository, with the
	// default --repo.
	for _, args := range [][]string{
		{"schema", "scaffold", "tasks", "--minimal", "--output", "-"},
		{"query", "explain", "SELECT 1"},
		{"repl", "--script", filepath.Join(dir, "db.yaml")},
		{"doc"},
		{"help"},
		{"help", "doc"},
		{"completion", "bash"},
	} {
		res := tr.invoke(args...)
		if res.Code != ExitInternal || res.Stdout != "" || !strings.HasPrefix(res.Stderr, "Error (internal): parse manifest version: ") {
			t.Errorf("ledgerdb %s: exit %d, stdout %q, stderr %q; today it fails on the manifest", strings.Join(args, " "), res.Code, res.Stdout, res.Stderr)
		}
	}
	tr.fails("schema scaffold needs a manifest it never uses", ExitInternal, "schema", "scaffold", "tasks", "--minimal", "--output", "-")

	// These run: they skip the manifest, or cobra answers before any pre-run.
	for _, args := range [][]string{
		{"version"},
		{"--version"},
		{"--help"},
		{"doc", "--help"},
		{"schema", "scaffold", "--help"},
	} {
		if res := tr.invoke(args...); res.Code != 0 || res.Stderr != "" {
			t.Errorf("ledgerdb %s: exit %d, stderr %q; today it does not load the manifest", strings.Join(args, " "), res.Code, res.Stderr)
		}
	}
	// doctor and repair report on the repository instead: here there is none.
	tr.fails("doctor", ExitInternal, "doctor")
	tr.fails("repair manifest", ExitInternal, "repair", "manifest")
	tr.finish()
}

// charCorruptStream commits to refs/heads/main of repo a document stream
// whose HEAD names a transaction file that does not exist, the way a
// damaged or hand-edited repository would. stream is the directory of the
// stream in the tree (documents/<collection>/<shard>/DOC_<hash>), which the
// reports of the verifiers print. It uses git plumbing on a private index
// file, and fails the test when a git command fails.
//
// Requires: git on PATH, and a repository whose main has a commit.
//
// Time: O(m) | Space: O(m), where m is the size of the tree of main, which
// read-tree and write-tree go through, plus the start of seven git
// processes.
func charCorruptStream(t *testing.T, repo, stream string) {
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
	blob := git("tx/missing.txpb\n", "hash-object", "-w", "--stdin")
	head := stream + "/HEAD"
	git("", "update-index", "--add", "--cacheinfo", "100644,"+blob+","+head)
	tree := git("", "write-tree")
	commit := git("", "commit-tree", tree, "-p", "refs/heads/main", "-m", "corrupt")
	git("", "update-ref", "refs/heads/main", commit)
}

// TestCharacterizationIntegrityIssues pins what the commands print for a
// repository with a broken stream: integrity verify lists the issue and still
// exits 0, --fail-on-issues prints the same report on stdout and then fails
// with a conflict (exit 4) on stderr, maintenance snapshot lists the stream
// it could not read, backup verify reports the archive as FAILED (exit 4),
// and restore refuses it unless --skip-verify is given.
//
// --fail-on-issues writes its result and then fails: the order (report first,
// error after), the two streams and the exit code are what a refactor of
// the command must keep. The verifier is also what backup verify and
// restore run on what they restored: the composition root gives the restore
// use case the same integrity verifier (Recovery.RestoreService).
func TestCharacterizationIntegrityIssues(t *testing.T) {
	charRequireGit(t, 2, 0)
	charIsolate(t)
	work := t.TempDir()
	repo := filepath.Join(work, "ledger")
	archive := filepath.Join(work, "backup.tar.gz")
	restored := filepath.Join(work, "restored")

	tr := newCharTranscript(t, "integrity_issues")
	tr.scrub.path("<repo>", repo)
	tr.scrub.path("<archive>", archive)
	tr.scrub.path("<restored>", restored)
	tr.setup("--repo", repo, "init", "--name", "demo")
	tr.setup("--repo", repo, "doc", "put", "tasks", "t1", "--payload", `{"title": "one"}`)
	tr.ok("integrity verify --fail-on-issues on a healthy repository", "--repo", repo, "integrity", "verify", "--fail-on-issues")
	charCorruptStream(t, repo, "documents/tasks/ab/ab/DOC_"+strings.Repeat("ab", 32))

	tr.ok("integrity verify reports issues and exits 0", "--repo", repo, "integrity", "verify")
	tr.ok("integrity verify --json", "--repo", repo, "--json", "integrity", "verify")
	tr.fails("integrity verify --fail-on-issues", ExitConflict, "--repo", repo, "integrity", "verify", "--fail-on-issues")
	tr.fails("integrity verify --fail-on-issues --json", ExitConflict, "--repo", repo, "--json", "integrity", "verify", "--fail-on-issues")
	tr.ok("integrity verify --incremental does not advance past an issue", "--repo", repo, "integrity", "verify", "--incremental")
	tr.ok("maintenance snapshot lists the stream it cannot read", "--repo", repo, "maintenance", "snapshot", "--dry-run")

	// A backup of that repository is a sound archive of unsound data: backup
	// verify prints its report and then fails, and restore removes what it
	// restored unless it is told not to verify.
	tr.attempt(func() bool {
		tr.setup("--repo", repo, "backup", "--output", archive)
		return charBackupHasFraction(t, archive)
	})
	tr.fails("backup verify of a repository with issues", ExitConflict, "backup", "verify", archive)
	tr.fails("backup verify of a repository with issues, --json", ExitConflict, "--json", "backup", "verify", archive)
	tr.fails("restore of a repository with issues", ExitConflict, "restore", "--input", archive, "--target", restored)
	if entries, err := os.ReadDir(restored); err == nil && len(entries) > 0 {
		t.Errorf("a restore that failed verification left %d entries in its target", len(entries))
	}
	tr.ok("restore --skip-verify of a repository with issues", "restore", "--input", archive, "--target", restored, "--skip-verify")
	tr.finish()
}

// TestCharacterizationBusyRepository pins the one conflict that is retryable:
// maintenance cannot take the repository lock while a writer holds it. The
// JSON error says "retryable": true, the text does not show it.
//
// The git adapter fails with an error that matches the domain sentinel
// domain.ErrRepoBusy, which errorClasses lists among the retryable
// conflicts. Losing the match would turn exit 4 with retryable into exit 1.
func TestCharacterizationBusyRepository(t *testing.T) {
	charRequireGit(t, 2, 0)
	charIsolate(t)
	repo := filepath.Join(t.TempDir(), "ledger")

	tr := newCharTranscript(t, "busy_repository")
	tr.scrub.path("<repo>", repo)
	tr.setup("--repo", repo, "init", "--name", "demo")
	tr.setup("--repo", repo, "doc", "put", "tasks", "t1", "--payload", `{"title": "one"}`)

	writer, err := gitrepo.LockRepoShared(context.Background(), repo, time.Second)
	if err != nil {
		t.Fatalf("take the shared repository lock: %v", err)
	}
	text := tr.invoke("--repo", repo, "maintenance", "run", "--lock-timeout", "50ms")
	asJSON := tr.invoke("--repo", repo, "--json", "maintenance", "run", "--lock-timeout", "50ms")
	if err := writer.Unlock(); err != nil {
		t.Fatalf("release the repository lock: %v", err)
	}
	tr.record("maintenance run while a writer holds the lock", []string{"--repo", repo, "maintenance", "run", "--lock-timeout", "50ms"}, text)
	tr.record("maintenance run while a writer holds the lock, --json", []string{"--repo", repo, "--json", "maintenance", "run", "--lock-timeout", "50ms"}, asJSON)
	if text.Code != ExitConflict || asJSON.Code != ExitConflict {
		t.Fatalf("exit %d and %d, want %d: %s %s", text.Code, asJSON.Code, ExitConflict, text.Stderr, asJSON.Stderr)
	}
	tr.finish()
}

// TestCharacterizationGCPruneWorkingDirectory pins where "maintenance gc
// --prune" checks its value: it asks git, and git runs in the current
// directory of the process, not in the repository of --repo.
//
// Pinned as is: when the current directory belongs to a git repository git
// cannot open (here a .git file that points nowhere, as a linked worktree
// whose main repository was moved), git fails before it reads the value, and
// the command reports a perfectly good "now" as an invalid expiry (exit 2).
// Without --prune nothing is checked and gc runs.
//
// The git adapter makes the check for the gc use case, and fails with an
// error that wraps domain.ErrInvalidPrune; whoever moves it must know that
// its answer depends on the working directory.
func TestCharacterizationGCPruneWorkingDirectory(t *testing.T) {
	charRequireGit(t, 2, 0)
	charIsolate(t)
	work := t.TempDir()
	repo := filepath.Join(work, "ledger")
	plain := filepath.Join(work, "plain")
	broken := filepath.Join(work, "broken")
	if err := os.MkdirAll(plain, 0o755); err != nil {
		t.Fatal(err)
	}
	charWriteFile(t, filepath.Join(broken, ".git"), "gitdir: "+filepath.Join(work, "gone")+"\n")

	tr := newCharTranscript(t, "gc_prune_working_directory")
	tr.scrub.path("<repo>", repo)
	tr.setup("--repo", repo, "init", "--name", "demo")
	tr.setup("--repo", repo, "doc", "put", "tasks", "t1", "--payload", `{"title": "one"}`)

	t.Chdir(plain)
	tr.ok("from a directory outside any git repository", "--repo", repo, "maintenance", "gc", "--prune", "now")
	tr.fails("a value git does not read as a date", ExitInvalid, "--repo", repo, "maintenance", "gc", "--prune", "someday")
	t.Chdir(broken)
	tr.fails("from a directory whose .git points nowhere", ExitInvalid, "--repo", repo, "maintenance", "gc", "--prune", "now")
	tr.ok("from the same directory, without --prune", "--repo", repo, "maintenance", "gc")
	tr.finish()
}

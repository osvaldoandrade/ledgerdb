package cli

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
)

// TestCharacterizationEnvironmentDefaults pins how each LEDGERDB_* variable
// the root command reads becomes the default of its global flag: the value is
// trimmed, an empty one keeps the built-in default, and a boolean is read
// with strconv.ParseBool.
//
// Pinned as is: a boolean value ParseBool does not know ("yes", "on", "off",
// "no") is ignored without a word, so LEDGERDB_AUTO_SYNC=off leaves the
// automatic sync on, and LEDGERDB_GIT_SIGN=yes leaves signing off. A string
// value is not checked here either: an unknown level, format or durability
// only fails when a command uses it (TestCharacterizationEnvironmentEffects).
//
// The defaults are read when the command tree is built (CommandTree, which
// builds it from its table of commands on the Deps and in the environment
// of the invocation): reading the environment later, or once per process,
// would change what "ledgerdb --help" and every command see.
//
// Each case builds its tree in an environment of its own, which holds its
// one variable and nothing else, so the cases set nothing in the test
// process and run in parallel.
func TestCharacterizationEnvironmentDefaults(t *testing.T) {
	t.Parallel()
	cases := []struct {
		variable string
		value    string
		flag     string
		want     string
	}{
		{"LEDGERDB_LOG_LEVEL", "", "log-level", "info"},
		{"LEDGERDB_LOG_LEVEL", "debug", "log-level", "debug"},
		{"LEDGERDB_LOG_LEVEL", "  warn\t", "log-level", "warn"},
		{"LEDGERDB_LOG_LEVEL", "   ", "log-level", "info"},
		{"LEDGERDB_LOG_LEVEL", "LOUD", "log-level", "LOUD"},

		{"LEDGERDB_LOG_FORMAT", "", "log-format", "text"},
		{"LEDGERDB_LOG_FORMAT", "json", "log-format", "json"},
		{"LEDGERDB_LOG_FORMAT", " JSON ", "log-format", "JSON"},

		{"LEDGERDB_DURABILITY", "", "durability", "full"},
		{"LEDGERDB_DURABILITY", "relaxed", "durability", "relaxed"},
		{"LEDGERDB_DURABILITY", " ordered ", "durability", "ordered"},
		{"LEDGERDB_DURABILITY", "bogus", "durability", "bogus"},

		{"LEDGERDB_GIT_SIGN_KEY", "", "sign-key", ""},
		{"LEDGERDB_GIT_SIGN_KEY", " ABCD1234 ", "sign-key", "ABCD1234"},

		{"LEDGERDB_GIT_SIGN", "", "sign", "false"},
		{"LEDGERDB_GIT_SIGN", "true", "sign", "true"},
		{"LEDGERDB_GIT_SIGN", "1", "sign", "true"},
		{"LEDGERDB_GIT_SIGN", " T ", "sign", "true"},
		{"LEDGERDB_GIT_SIGN", "TRUE", "sign", "true"},
		{"LEDGERDB_GIT_SIGN", "false", "sign", "false"},
		{"LEDGERDB_GIT_SIGN", "yes", "sign", "false"},
		{"LEDGERDB_GIT_SIGN", "on", "sign", "false"},

		{"LEDGERDB_AUTO_SYNC", "", "sync", "true"},
		{"LEDGERDB_AUTO_SYNC", "false", "sync", "false"},
		{"LEDGERDB_AUTO_SYNC", "0", "sync", "false"},
		{"LEDGERDB_AUTO_SYNC", "F", "sync", "false"},
		{"LEDGERDB_AUTO_SYNC", "true", "sync", "true"},
		{"LEDGERDB_AUTO_SYNC", "off", "sync", "true"},
		{"LEDGERDB_AUTO_SYNC", "no", "sync", "true"},
	}
	for _, tc := range cases {
		t.Run(tc.variable+"="+tc.value, func(t *testing.T) {
			t.Parallel()
			flag := CommandTree(Deps{}, testEnv{tc.variable: tc.value}.get, false).PersistentFlags().Lookup(tc.flag)
			if flag == nil {
				t.Fatalf("--%s is not a global flag", tc.flag)
			}
			if flag.DefValue != tc.want || flag.Value.String() != tc.want {
				t.Fatalf("with %s=%q the default of --%s is %q (value %q), want %q",
					tc.variable, tc.value, tc.flag, flag.DefValue, flag.Value.String(), tc.want)
			}
		})
	}

	// --repo and --json have no variable: no LEDGERDB_* value changes them.
	flags := CommandTree(Deps{}, testEnv{"LEDGERDB_REPO": "set", "LEDGERDB_JSON": "set"}.get, false).PersistentFlags()
	if repo, asJSON := flags.Lookup("repo").DefValue, flags.Lookup("json").DefValue; repo != "." || asJSON != "false" {
		t.Fatalf("defaults of --repo and --json are %q and %q, want \".\" and \"false\"", repo, asJSON)
	}
}

// TestCharacterizationEnvironmentEffects pins what a command does with a
// default that came from the environment, and that the flag on the command
// line wins over the variable:
//
//   - LEDGERDB_DURABILITY is only checked by a write: an unknown value fails
//     it (exit 2) and leaves reads alone;
//   - LEDGERDB_LOG_LEVEL and LEDGERDB_LOG_FORMAT are checked by every command
//     that configures the logger, which "version" does not.
//
// The values travel from the root options to the logger (configure) and, in
// the Config of the invocation, to the store of the use case a command asks
// Deps for, which checks the durability when it writes: a command that
// asked for its use case without that Config would ignore them.
func TestCharacterizationEnvironmentEffects(t *testing.T) {
	charIsolate(t)
	repo := filepath.Join(t.TempDir(), "ledger")

	tr := newCharTranscript(t, "environment")
	tr.scrub.path("<repo>", repo)
	tr.setup("--repo", repo, "init", "--name", "demo")
	tr.setup("--repo", repo, "doc", "put", "tasks", "t1", "--payload", `{"title": "one"}`)
	// From here on only the variable of each section is set.
	t.Setenv("LEDGERDB_DURABILITY", "")
	with := func(variable, value string, steps func()) {
		t.Helper()
		t.Setenv(variable, value)
		tr.section("with " + variable + "=" + value)
		steps()
		t.Setenv(variable, "")
	}

	with("LEDGERDB_DURABILITY", "bogus", func() {
		tr.fails("a write checks the durability", ExitInvalid, "--repo", repo, "doc", "put", "tasks", "t2", "--payload", "{}")
		tr.ok("a read does not", "--repo", repo, "doc", "get", "tasks", "t1")
		tr.ok("--durability wins over the variable", "--repo", repo, "--durability", "relaxed", "doc", "put", "tasks", "t2", "--payload", "{}")
	})
	with("LEDGERDB_DURABILITY", "ORDERED", func() {
		tr.ok("the durability is not case sensitive", "--repo", repo, "doc", "put", "tasks", "t3", "--payload", "{}")
	})
	with("LEDGERDB_LOG_LEVEL", "loud", func() {
		tr.fails("a command that configures the logger checks the level", ExitInvalid, "--repo", repo, "status")
		tr.fails("so does doctor, which skips the manifest", ExitInvalid, "--repo", repo, "doctor")
		tr.ok("--log-level wins over the variable", "--repo", repo, "--log-level", "warn", "doc", "get", "tasks", "t1")
		tr.ok("version does not configure the logger", "version")
	})
	with("LEDGERDB_LOG_LEVEL", "WARNING", func() {
		tr.ok("the level is not case sensitive and has aliases", "--repo", repo, "doc", "get", "tasks", "t1")
	})
	with("LEDGERDB_LOG_FORMAT", "xml", func() {
		tr.fails("a command that configures the logger checks the format", ExitInvalid, "--repo", repo, "status")
		tr.ok("--log-format wins over the variable", "--repo", repo, "--log-format", "json", "doc", "get", "tasks", "t1")
	})
	tr.finish()
}

// TestCharacterizationAutoSyncVariable pins the effect of LEDGERDB_AUTO_SYNC
// on a write to a repository with an origin: with "false" the commit stays
// local, and --sync on the command line publishes it all the same.
//
// Pinned as is: "off" is not a boolean for strconv.ParseBool, so the variable
// is ignored and the write is published.
//
// The automatic sync wraps every write command (runWithAutoSync) with a fetch
// before and a sync after, through the Remote dependencies of the invocation,
// on a store with the settings of the write.
func TestCharacterizationAutoSyncVariable(t *testing.T) {
	charRequireGit(t, 2, 0)
	charIsolate(t)
	work := t.TempDir()
	remote := filepath.Join(work, "origin.git")
	repo := filepath.Join(work, "ledger")
	charRemote(t, remote)
	run := func(args ...string) {
		t.Helper()
		if code, _, stderr := charInvoke(t, append([]string{"--repo", repo}, args...)...); code != 0 {
			t.Fatalf("ledgerdb %s: exit %d: %s", strings.Join(args, " "), code, stderr)
		}
	}
	published := func() bool {
		t.Helper()
		return mainRefForTest(t, remote) == mainRefForTest(t, repo)
	}
	run("init", "--name", "team", "--remote", remote)

	run("doc", "put", "users", "a", "--payload", "{}")
	if !published() {
		t.Fatal("without the variable a write is published")
	}
	t.Setenv("LEDGERDB_AUTO_SYNC", "false")
	run("doc", "put", "users", "b", "--payload", "{}")
	if published() {
		t.Fatal("with LEDGERDB_AUTO_SYNC=false a write stays local")
	}
	run("--sync", "doc", "put", "users", "c", "--payload", "{}")
	if !published() {
		t.Fatal("--sync wins over LEDGERDB_AUTO_SYNC=false")
	}
	t.Setenv("LEDGERDB_AUTO_SYNC", "true")
	run("--sync=false", "doc", "put", "users", "d", "--payload", "{}")
	if published() {
		t.Fatal("--sync=false wins over LEDGERDB_AUTO_SYNC=true")
	}
	t.Setenv("LEDGERDB_AUTO_SYNC", "off")
	run("doc", "put", "users", "e", "--payload", "{}")
	if !published() {
		t.Fatal("LEDGERDB_AUTO_SYNC=off is ignored today: the write is published")
	}
}

// charFakeGPG is what git runs instead of gpg: it records its arguments in
// the file $CHARACTERIZATION_GPG_LOG names and answers like a successful
// signature. It is a POSIX shell script, so TestCharacterizationSigning
// does not run on Windows.
const charFakeGPG = `#!/bin/sh
echo "$@" >> "$CHARACTERIZATION_GPG_LOG"
cat > /dev/null
echo "[GNUPG:] SIG_CREATED D 1 8 00 1700000000 0123456789ABCDEF0123456789ABCDEF01234567" >&2
printf -- '-----BEGIN PGP SIGNATURE-----\n\nZmFrZQ==\n-----END PGP SIGNATURE-----\n'
`

// TestCharacterizationSigning pins what --sign, --sign-key and their
// variables do to a write: without them the commit is written in-process and
// carries no signature; with them it is made by "git commit-tree -S", with
// the key when one is given. A key alone turns signing on.
//
// Pinned as is: a key also turns signing on against an explicit --sign=false.
//
// git signs through a stand-in for gpg (gpg.program, set for this test with
// charGitConfig), which records the key git asked for. Every command that
// writes asks Deps for its use case with the Config of the root options,
// which carries --sign and --sign-key to the store; a command that asked
// without it would silently write unsigned commits.
func TestCharacterizationSigning(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the stand-in for gpg is a shell script, which git for Windows cannot be relied on to run")
	}
	// GIT_CONFIG_COUNT is read since git 2.31.
	charRequireGit(t, 2, 31)
	charIsolate(t)
	work := t.TempDir()
	repo := filepath.Join(work, "ledger")
	gpgLog := filepath.Join(work, "gpg.log")
	gpg := filepath.Join(work, "fake-gpg")
	if err := os.WriteFile(gpg, []byte(charFakeGPG), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CHARACTERIZATION_GPG_LOG", gpgLog)
	charGitConfig(t,
		"gpg.program", gpg,
		"gpg.format", "openpgp",
		// The key git uses when LedgerDB names none.
		"user.signingkey", "DEFAULT-KEY",
	)

	if code, _, stderr := charInvoke(t, "--repo", repo, "init", "--name", "demo"); code != 0 {
		t.Fatalf("init: exit %d: %s", code, stderr)
	}
	// signedWith runs a write and returns the key its commit was signed
	// with, or "" for an unsigned commit.
	signedWith := func(env map[string]string, args ...string) string {
		t.Helper()
		if err := os.Remove(gpgLog); err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		for key, value := range env {
			t.Setenv(key, value)
		}
		code, _, stderr := charInvoke(t, append([]string{"--repo", repo}, args...)...)
		for key := range env {
			t.Setenv(key, "")
		}
		if code != 0 {
			t.Fatalf("ledgerdb %s: exit %d: %s", strings.Join(args, " "), code, stderr)
		}
		handle, err := git.PlainOpen(repo)
		if err != nil {
			t.Fatal(err)
		}
		ref, err := handle.Reference(plumbing.NewBranchReferenceName("main"), true)
		if err != nil {
			t.Fatal(err)
		}
		commit, err := handle.CommitObject(ref.Hash())
		if err != nil {
			t.Fatal(err)
		}
		calls, err := os.ReadFile(gpgLog)
		if os.IsNotExist(err) {
			if commit.PGPSignature != "" {
				t.Fatalf("ledgerdb %s: a signed commit without a call to gpg", strings.Join(args, " "))
			}
			return ""
		}
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(commit.PGPSignature, "BEGIN PGP SIGNATURE") {
			t.Fatalf("ledgerdb %s: gpg was called (%q) but the commit carries no signature", strings.Join(args, " "), calls)
		}
		// git calls: gpg --status-fd=2 -bsau <key>
		key, found := strings.CutPrefix(strings.TrimSpace(string(calls)), "--status-fd=2 -bsau ")
		if !found {
			t.Fatalf("ledgerdb %s: unexpected call to gpg: %q", strings.Join(args, " "), calls)
		}
		return key
	}
	put := func(id string) []string {
		return []string{"doc", "put", "tasks", id, "--payload", `{"n": 1}`}
	}

	cases := []struct {
		name string
		env  map[string]string
		args []string
		want string
	}{
		{name: "no flag: unsigned", args: put("a"), want: ""},
		{name: "--sign", args: append([]string{"--sign"}, put("b")...), want: "DEFAULT-KEY"},
		{name: "--sign-key alone signs", args: append([]string{"--sign-key", "FLAG-KEY"}, put("c")...), want: "FLAG-KEY"},
		{name: "LEDGERDB_GIT_SIGN", env: map[string]string{"LEDGERDB_GIT_SIGN": "true"}, args: put("d"), want: "DEFAULT-KEY"},
		{name: "LEDGERDB_GIT_SIGN_KEY alone signs", env: map[string]string{"LEDGERDB_GIT_SIGN_KEY": "ENV-KEY"}, args: put("e"), want: "ENV-KEY"},
		{name: "--sign=false wins over LEDGERDB_GIT_SIGN", env: map[string]string{"LEDGERDB_GIT_SIGN": "true"}, args: append([]string{"--sign=false"}, put("f")...), want: ""},
		{name: "--sign-key wins over LEDGERDB_GIT_SIGN_KEY", env: map[string]string{"LEDGERDB_GIT_SIGN_KEY": "ENV-KEY"}, args: append([]string{"--sign-key", "FLAG-KEY"}, put("g")...), want: "FLAG-KEY"},
		// Pinned as is: the key decides, whatever --sign says.
		{name: "a key signs against --sign=false", env: map[string]string{"LEDGERDB_GIT_SIGN_KEY": "ENV-KEY"}, args: append([]string{"--sign=false"}, put("h")...), want: "ENV-KEY"},

		// Every command that writes a commit signs it.
		{name: "doc patch", args: []string{"--sign-key", "K", "doc", "patch", "tasks", "a", "--ops", `[{"op":"replace","path":"/n","value":2}]`}, want: "K"},
		{name: "doc patch again", args: []string{"--sign-key", "K", "doc", "patch", "tasks", "a", "--ops", `[{"op":"replace","path":"/n","value":3}]`}, want: "K"},
		{name: "maintenance snapshot", args: []string{"--sign-key", "K", "maintenance", "snapshot", "--threshold", "2"}, want: "K"},
		{name: "doc delete", args: []string{"--sign-key", "K", "doc", "delete", "tasks", "b"}, want: "K"},
	}
	for _, tc := range cases {
		if got := signedWith(tc.env, tc.args...); got != tc.want {
			t.Errorf("%s: commit signed with %q, want %q", tc.name, got, tc.want)
		}
	}
}

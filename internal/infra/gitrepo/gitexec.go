package gitrepo

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
)

// gitProgram is the git a runtime starts: the binary and the environment
// its processes start from. It is the test boundary of the runner: a test
// gives its runtime a git of its own (a configuration, an identity, a fake
// binary) without touching the environment of the test process, so tests
// that run git can run side by side.
//
// Invariants: the zero value is production: the binary is "git", found on
// PATH, and the environment is that of this process, both read each time a
// command runs, so a variable or a git installed later is seen.
// Concurrency: plain fields, set before the runtime runs its first command
// and only read after.
type gitProgram struct {
	// bin is the path or name of the binary; "" is "git".
	bin string
	// env returns the environment a command starts from, before the runner
	// cleans and extends it; nil is os.Environ.
	env func() []string
}

// name returns the binary to start: bin, or "git".
func (g gitProgram) name() string {
	if g.bin != "" {
		return g.bin
	}
	return "git"
}

// environ returns the environment a command starts from: env's, or that of
// this process.
//
// Time: O(v) | Space: O(v), where v is the number of variables.
func (g gitProgram) environ() []string {
	if g.env != nil {
		return g.env()
	}
	return os.Environ()
}

// look reports whether the binary can be started: nil, or the error of
// exec.LookPath, which wraps exec.ErrNotFound when no directory of PATH
// holds it. The operations that have something to say before git runs, or
// something to do without it, ask first.
//
// Time: O(p) | Space: O(1), where p is the number of directories on PATH.
func (g gitProgram) look() error {
	_, err := exec.LookPath(g.name())
	return err
}

// gitExtra is a set of rows of gitExtras: what one call adds to the plain
// run of git.
type gitExtra uint8

// The rows of gitExtras, one bit each.
const (
	// gitRemote is for the commands that talk to origin (push, fetch,
	// clone): git starts no gc or maintenance of its own after them, never
	// opens a credential dialog, and a repository it creates keeps its refs
	// in files.
	gitRemote gitExtra = 1 << iota
	// gitNoAskpass sends the questions ssh would ask on the terminal to an
	// askpass that answers none.
	gitNoAskpass
	// gitFsyncObject makes git flush the loose object it writes before it
	// renames it into place.
	gitFsyncObject
	// gitAsLedger makes LedgerDB the author and the committer of the commit
	// git writes, dated now in the zone of the machine.
	gitAsLedger
)

// gitExtras is the table of what a call may add to the plain run of git:
// for each bit of gitExtra, in the order of the constants, the -c settings
// that go before the command and the variables set over the environment. A
// row with unless is left out when the environment the command starts from
// already gives that variable a value: the caller's own setup wins.
// Read-only.
var gitExtras = [...]struct {
	config []string
	env    []string
	unless string
}{
	{
		config: []string{"gc.auto=0", "maintenance.auto=false"},
		// GCM_INTERACTIVE keeps the credential manager of git for Windows
		// from opening a window. A repository git creates keeps its refs in
		// files, whatever init.defaultRefFormat says: go-git cannot open one
		// that keeps them in a reftable. Releases without this variable have
		// no other format.
		env: []string{"GCM_INTERACTIVE=never", "GIT_DEFAULT_REF_FORMAT=files"},
	},
	{
		// ssh asks for passphrases, passwords and host key confirmations on
		// the terminal, whatever GIT_TERMINAL_PROMPT says.
		// SSH_ASKPASS_REQUIRE=force (OpenSSH 8.4 and later) sends these
		// questions to SSH_ASKPASS instead, and false answers none of them:
		// ssh skips the key or refuses the host. git asks SSH_ASKPASS for
		// HTTPS credentials too when neither GIT_ASKPASS nor core.askPass is
		// set, so no askpass dialog opens either. A caller that set
		// SSH_ASKPASS_REQUIRE keeps its own setup.
		env:    []string{"SSH_ASKPASS_REQUIRE=force", "SSH_ASKPASS=false"},
		unless: "SSH_ASKPASS_REQUIRE",
	},
	{
		// git >= 2.36; older versions ignore the keys.
		config: []string{"core.fsync=loose-object", "core.fsyncMethod=fsync"},
	},
	{
		env: []string{
			"GIT_AUTHOR_NAME=ledgerdb", "GIT_AUTHOR_EMAIL=ledgerdb@local",
			"GIT_COMMITTER_NAME=ledgerdb", "GIT_COMMITTER_EMAIL=ledgerdb@local",
		},
	},
}

// gitCall says how one run of git differs from the plain one.
type gitCall struct {
	// label names the command in its errors; "" is "git <command>".
	label string
	// extras are the rows of gitExtras the command needs.
	extras gitExtra
	// env holds the variables of this call alone (the identity and the dates
	// of one commit), set after those of extras. runGitIn adds the ceiling
	// of git's discovery to them.
	env []string
	// cut, when not zero, is how many bytes of git's stderr an error
	// keeps, the rest being marked as cut (truncateOutput). Maintenance
	// cuts: fsck of a damaged repository can name every broken object. The
	// other commands quote git whole, as they always did.
	cut int
	// gitDir, when not empty, is the git directory runGitIn names to git
	// (--git-dir) instead of letting git find the repository in the
	// directory it is started in. Maintenance always ran git that way, on
	// the directory requireGitDir finds, and keeps doing so, pinned as
	// found, with what it brings: git does not check who owns a repository
	// it is given by name, and takes one that go-git created for a
	// checkout of its own directory. See runGitIn.
	gitDir string
}

// gitOutput is what a git process wrote to its standard output and error.
type gitOutput struct {
	stdout string
	stderr string
}

// combined returns both streams as one text for a report: each trimmed,
// joined by a newline and trimmed again.
//
// Time: O(n) | Space: O(n), where n is the size of the output.
func (o gitOutput) combined() string {
	return strings.TrimSpace(strings.TrimSpace(o.stdout) + "\n" + strings.TrimSpace(o.stderr))
}

// gitEnvRedirects are variables that would point git at another repository,
// object store or index than the one the runner was asked to work on.
// Read-only.
var gitEnvRedirects = []string{
	"GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_OBJECT_DIRECTORY",
	"GIT_ALTERNATE_OBJECT_DIRECTORIES", "GIT_COMMON_DIR", "GIT_NAMESPACE",
}

// gitEnv returns the environment of the git process of call: the
// environment base without the gitEnvRedirects (matched in any case, as
// Windows names variables) and with GIT_TERMINAL_PROMPT=0 in place of the
// value it had, so that git works on the repository it was given and never
// waits for a terminal; then the variables of the rows of gitExtras call
// names, then call.env. A later variable wins over an earlier one of the
// same name (os/exec keeps the last).
//
// Time: O(v·r) | Space: O(v), where v is the number of variables and r is
// len(gitEnvRedirects).
func gitEnv(base []string, call gitCall) []string {
	kept := make([]string, 0, len(base)+8+len(call.env))
	for _, kv := range base {
		name, _, _ := strings.Cut(kv, "=")
		redirects := slices.ContainsFunc(gitEnvRedirects, func(v string) bool { return strings.EqualFold(name, v) })
		if !redirects && name != "GIT_TERMINAL_PROMPT" {
			kept = append(kept, kv)
		}
	}
	kept = append(kept, "GIT_TERMINAL_PROMPT=0")
	for i, row := range gitExtras {
		if call.extras&(1<<i) == 0 || (row.unless != "" && envSet(base, row.unless)) {
			continue
		}
		kept = append(kept, row.env...)
	}
	return append(kept, call.env...)
}

// envSet reports whether env gives the variable name a value that is not
// empty, as os.Getenv would for the process that starts from env: of
// several entries for name the last one counts, and Windows names
// variables in any case.
//
// Time: O(v) | Space: O(1), where v is len(env).
func envSet(env []string, name string) bool {
	for i := len(env) - 1; i >= 0; i-- {
		key, value, _ := strings.Cut(env[i], "=")
		if key == name || (runtime.GOOS == "windows" && strings.EqualFold(key, name)) {
			return value != ""
		}
	}
	return false
}

// runGit is the one place this package starts git. It runs git with args,
// bound to no repository (git version, git config, git clone), with the
// environment and the settings call names, its output captured and its
// stdin empty: nothing reaches the streams of this process (serve speaks
// its protocol on stdout) and git never waits for a terminal.
//
// Requires: args[0] is the git command, unless call.label is set.
// Guarantees: the command line is git, the -c settings of call.extras in
// table order, then args; the environment is gitEnv's, so no exported
// GIT_DIR, GIT_OBJECT_DIRECTORY or kin can point git at another repository;
// git has exited when it returns. The output comes back also with an error.
// Errors: "<label>: <ctx.Err()>", wrapping ctx.Err(), when ctx ended before
// git did (ctx kills git); otherwise gitFailure's "<label>: <cause>:
// <stderr>", with stderr cut as call.cut says: the cause, which
// errors.Unwrap gives, is an *exec.ExitError when git failed, and wraps
// exec.ErrNotFound when there is no git.
// Concurrency: safe from any goroutine; it reads the runtime's git, which
// never changes while commands run.
//
// Time: O(g) | Space: O(e), where g is the work of the git command and e the
// size of its output.
func (rt *Runtime) runGit(ctx context.Context, call gitCall, args ...string) (gitOutput, error) {
	if call.label == "" {
		call.label = "git " + args[0]
	}
	argv := make([]string, 0, len(args)+4)
	for i, row := range gitExtras {
		if call.extras&(1<<i) == 0 {
			continue
		}
		for _, setting := range row.config {
			argv = append(argv, "-c", setting)
		}
	}
	cmd := exec.CommandContext(ctx, rt.git.name(), append(argv, args...)...)
	cmd.Env = gitEnv(rt.git.environ(), call)
	// A nil Stdin reads from the null device: git and its helpers can never
	// consume (or block on) the caller's stdin.
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	out := gitOutput{stdout: stdout.String(), stderr: stderr.String()}
	switch ctxErr := ctx.Err(); {
	case err == nil:
		return out, nil
	case ctxErr != nil:
		return out, fmt.Errorf("%s: %w", call.label, ctxErr)
	case call.cut > 0:
		return out, gitFailure(call.label, err, truncateOutput(out.stderr, call.cut))
	default:
		return out, gitFailure(call.label, err, out.stderr)
	}
}

// runGitIn is runGit on exactly one repository, the one at repoPath: git is
// started there (-C <repoPath, made absolute>) and finds the repository
// itself, as it always did, but may look no further up than that directory
// (GIT_CEILING_DIRECTORIES names its parent), so a repository that encloses
// repoPath is never used in its place; and the environment cannot send git
// elsewhere either (gitEnv).
//
// Requires: as runGit. repoPath need not hold a repository: git then fails
// with "not a git repository", and the callers that promise another error
// check first (requireGitDir, requireRepository).
// Guarantees: the command line is what it was before the runner existed but
// for the absolute path: git -C <path> <command>. Git discovers the
// repository in its working directory and therefore decides everything
// discovery decides: whether the repository is bare (one that is its own
// git directory is, so gc writes the bitmap of its pack), where the work
// tree of a checkout is, and whether the repository may be trusted. A
// repository that another user owns is refused ("detected dubious
// ownership", unless safe.directory lists it) before git reads its
// configuration, which names programs git would run (gpg.program,
// gpg.ssh.program, core.sshCommand, core.hooksPath and the hooks
// themselves). A relative repoPath, the blank one included, is resolved
// against the working directory of this process.
// With call.gitDir git is not left to discover anything: it gets
// --git-dir=<call.gitDir, made absolute> after -C, the command line
// maintenance always had, and no ceiling; it then neither checks the owner
// nor concludes that a repository is bare.
// Errors: "<label>: <cause>" when the working directory a relative path
// needs cannot be named; those of runGit.
// Concurrency: as runGit.
// Why a ceiling and not --git-dir: a git directory given by name is one git
// trusts without looking, so naming it, which this runner did for a while,
// switched the ownership check off for every command and made each of them
// obey the configuration of a repository anyone might have prepared. The
// ceiling keeps discovery, and with it the check, while taking away the one
// thing discovery did wrong here, the climb.
//
// Time: O(g) | Space: O(e), as for runGit, plus the cost of gitCeiling.
func (rt *Runtime) runGitIn(ctx context.Context, repoPath string, call gitCall, args ...string) (gitOutput, error) {
	if call.label == "" {
		call.label = "git " + args[0]
	}
	dir, err := filepath.Abs(repoPath)
	if err != nil {
		return gitOutput{}, fmt.Errorf("%s: %w", call.label, err)
	}
	if call.gitDir != "" {
		// Absolute: git reads --git-dir after -C, so a relative one
		// would be resolved twice.
		gitDir, err := filepath.Abs(call.gitDir)
		if err != nil {
			return gitOutput{}, fmt.Errorf("%s: %w", call.label, err)
		}
		return rt.runGit(ctx, call, append([]string{"-C", dir, "--git-dir=" + gitDir}, args...)...)
	}
	// A slice of its own: the caller's may have room, and is not ours.
	call.env = append(slices.Clip(call.env), gitCeiling(dir))
	return rt.runGit(ctx, call, append([]string{"-C", dir}, args...)...)
}

// gitCeiling returns the variable that keeps the discovery of a git started
// in dir from leaving it: GIT_CEILING_DIRECTORIES with the parent of dir,
// the directory git may not climb into. Git then looks for a repository in
// dir and nowhere else.
//
// Requires: dir is absolute.
// Guarantees: the parent is that of dir as the kernel names it
// (physicalDir), because git compares the ceiling, as text, with its own
// working directory, which the kernel names: the parent of a symbolic link
// is not the parent of the directory the link leads to, and on a volume
// that ignores letter case a path typed in another case is not the text
// git sees. A ceiling the kernel named is marked as needing no resolution
// of its own (physicalCeiling). For the root of a file system the ceiling
// is the root itself, above which there is nothing to find. When dir
// cannot be asked about (it does not exist, and git fails there too, or it
// may not be opened), the parent is that of dir as given, whose links git
// resolves itself.
// A ceiling is one entry of a list and git has no way to quote the
// separator: a parent whose path contains it (":" on POSIX) gives no
// ceiling, and git then climbs from a directory that is not a repository,
// as it did before there was one.
//
// Time: O(d) | Space: O(d), where d is the length of dir: a few system
// calls (see physicalDir).
func gitCeiling(dir string) string {
	physical, err := physicalDir(dir)
	if err != nil {
		return "GIT_CEILING_DIRECTORIES=" + filepath.Dir(dir)
	}
	return "GIT_CEILING_DIRECTORIES=" + physicalCeiling + filepath.Dir(physical)
}

// runRemoteGit runs one of the commands that talk to origin when go-git
// could not (push and fetch in the repository at repoPath, clone with no
// repository, repoPath being empty): runGit, or runGitIn, with the rows
// gitRemote and gitNoAskpass, so that git starts no gc of its own and
// nothing prompts.
//
// Guarantees: with an empty repoPath git runs in the working directory, as
// it always did for these commands: a clone needs no repository, and a
// store bound to the blank path had its repository opened there by go-git.
// Errors: ctx.Err() itself, before git starts, when ctx has ended by then;
// those of runGit and runGitIn: "git <command>: <cause>: <stderr>", git's
// stderr whole.
// Concurrency: as runGit.
//
// Time: O(g) | Space: O(e), as for runGit.
func (rt *Runtime) runRemoteGit(ctx context.Context, repoPath string, args ...string) (gitOutput, error) {
	if err := ctx.Err(); err != nil {
		return gitOutput{}, err
	}
	call := gitCall{extras: gitRemote | gitNoAskpass}
	if repoPath == "" {
		return rt.runGit(ctx, call, args...)
	}
	return rt.runGitIn(ctx, repoPath, call, args...)
}

// gitFailure is the error of a git command that failed with err: label, err
// wrapped, and what git wrote on stderr when it wrote anything, so that the
// user reads git's own diagnosis.
//
// Time: O(e) | Space: O(e), where e is len(stderr).
func gitFailure(label string, err error, stderr string) error {
	if msg := strings.TrimSpace(stderr); msg != "" {
		return fmt.Errorf("%s: %w: %s", label, err, msg)
	}
	return fmt.Errorf("%s: %w", label, err)
}

// truncateOutput trims value and cuts what is left after limit bytes,
// marking the cut with "...(truncated)". The cut may split a multi-byte
// character.
//
// Time: O(n) | Space: O(limit), where n is len(value).
func truncateOutput(value string, limit int) string {
	value = strings.TrimSpace(value)
	if len(value) <= limit {
		return value
	}
	return value[:limit] + "...(truncated)"
}

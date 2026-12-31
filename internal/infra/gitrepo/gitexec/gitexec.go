package gitexec

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"
)

// Program is the git a runtime starts: the binary and the environment
// its processes start from, with the runner that starts them (Run, RunIn,
// RunRemote). It is the test boundary of the runner: a test gives its
// runtime a git of its own (a configuration, an identity, a fake binary)
// without touching the environment of the test process, so tests that run
// git can run side by side.
//
// Invariants: the zero value is production: the binary is "git", found on
// PATH, and the environment is that of this process, both read each time a
// command runs, so a variable or a git installed later is seen.
// Concurrency: plain fields, set before the first command of the program
// runs and only read after. The methods have value receivers and keep
// nothing, so any number of commands may run at once.
// Why exported fields: production leaves them at zero; the tests that give
// a runtime a git of its own set them from another package (newTestRuntime,
// gitSetenv and fakeGit of the tests of gitrepo).
type Program struct {
	// Bin is the path or name of the binary; "" is "git".
	Bin string
	// Env returns the environment a command starts from, before the runner
	// cleans and extends it; nil is os.Environ.
	Env func() []string
	// WaitDelay is how long the runner waits for the output of a git that
	// has exited, or was killed, before it stops reading; 0 is
	// gitWaitDelay. Tests shorten it.
	WaitDelay time.Duration
}

// gitWaitDelay is how long the runner goes on reading the output of a git
// process once that process is gone. Git's own output is in the pipe by
// then, so the wait only matters when a process git started, and left
// behind, still holds the pipe: a credential or ssh helper that stays
// around, or the children of a git the context killed.
const gitWaitDelay = 2 * time.Second

// Name returns the binary to start: Bin, or "git".
func (g Program) Name() string {
	if g.Bin != "" {
		return g.Bin
	}
	return "git"
}

// Environ returns the environment a command starts from: Env's, or that of
// this process.
//
// Time: O(v) | Space: O(v), where v is the number of variables.
func (g Program) Environ() []string {
	if g.Env != nil {
		return g.Env()
	}
	return os.Environ()
}

// Look reports whether the binary can be started: nil, or the error of
// exec.LookPath, which wraps exec.ErrNotFound when no directory of PATH
// holds it. The operations that have something to say before git runs, or
// something to do without it, ask first.
//
// Time: O(p) | Space: O(1), where p is the number of directories on PATH.
func (g Program) Look() error {
	_, err := exec.LookPath(g.Name())
	return err
}

// Extra is a set of rows of gitExtras: what one call adds to the plain
// run of git.
type Extra uint8

// The rows of gitExtras, one bit each. The two a caller may ask for are
// exported; the two of the commands that talk to origin are RunRemote's.
const (
	// gitRemote is for the commands that talk to origin (push, fetch,
	// clone): git starts no gc or maintenance of its own after them, never
	// opens a credential dialog, and a repository it creates keeps its refs
	// in files.
	gitRemote Extra = 1 << iota
	// gitNoAskpass sends the questions ssh would ask on the terminal to an
	// askpass that answers none.
	gitNoAskpass
	// FsyncObject makes git flush the loose object it writes before it
	// renames it into place.
	FsyncObject
	// AsLedger makes LedgerDB the author and the committer of the commit
	// git writes, dated now in the zone of the machine.
	AsLedger
)

// gitExtras is the table of what a call may add to the plain run of git:
// for each bit of Extra, in the order of the constants, the -c settings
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

// Call says how one run of git differs from the plain one.
type Call struct {
	// Label names the command in its errors; "" is "git <command>".
	Label string
	// Extras are the rows of gitExtras the command needs.
	Extras Extra
	// Env holds the variables of this call alone (the identity and the dates
	// of one commit), set after those of Extras. RunIn adds the ceiling of
	// git's discovery to them.
	Env []string
	// Cut, when not zero, is how many bytes of git's stderr an error
	// keeps, the rest being marked as cut (TruncateOutput). Maintenance
	// cuts: fsck of a damaged repository can name every broken object. The
	// other commands quote git whole.
	Cut int
	// Found is what a caller that runs several commands on one repository
	// found for the first one and hands to the others, which then do not
	// ask again. The zero value makes every call find its own.
	Found Found
	// Lock is an open file git inherits, and every process git starts with
	// it; nil is none. Maintenance hands the lock file of the repository
	// over: the lock is held on the open file, so it then lasts for as long
	// as git works on the repository, also when the process that took it
	// is killed meanwhile. Not handed over on Windows (see Run).
	Lock *os.File
}

// Found is what does not change between the git commands of one run on
// one repository and costs system calls to find. Maintenance, which runs
// four or five commands, finds it once (the Maintainer of package gitrepo).
type Found struct {
	// Program is the git binary as PATH gives it (exec.LookPath of
	// Program.Name); "" makes Run search PATH, as every other call does.
	Program string
	// Ceiling is the ceiling of git's discovery for the repository (the
	// function Ceiling); "" makes RunIn ask the kernel for it.
	Ceiling string
}

// Output is what a git process wrote to its standard output (Stdout) and to
// its standard error (Stderr), as written: whole up to maxCapture bytes
// each, and without what git wrote past them.
type Output struct {
	Stdout string
	Stderr string
}

// maxCapture bounds what the runner keeps of each stream of a git process
// (1 MiB): the commands the adapter runs answer in a line or a screen, and
// a git that writes without end (fsck of a damaged repository, a helper
// that loops) must not fill the memory of the process. It is far above
// what any caller reads or quotes.
const maxCapture = 1 << 20

// truncatedMark ends a text of git that was cut.
const truncatedMark = "...(truncated)"

// capture keeps the first maxCapture bytes of one stream of a git process
// and drops the rest, which it still reads, so that git never blocks on a
// full pipe.
//
// Invariants: kept never passes maxCapture bytes; cut reports that git
// wrote more.
// Concurrency: os/exec feeds each stream from one goroutine of its own, and
// the runner reads the capture once that goroutine is done (Cmd.Run).
// Why the buffer is a field and not embedded: an embedded one would give
// the capture every method of bytes.Buffer, and the binary a copy of each.
type capture struct {
	kept bytes.Buffer
	cut  bool
	// limit bounds the reader ReadFrom hands the buffer; it lives here so
	// that a capture costs no allocation of its own.
	limit io.LimitedReader
}

// Write keeps what of p still fits and reports all of it as written.
//
// Time: O(n) | Space: O(n) amortized, where n is len(p), at most what is
// left of maxCapture.
func (c *capture) Write(p []byte) (int, error) {
	if room := maxCapture - c.kept.Len(); len(p) > room {
		c.cut = true
		c.kept.Write(p[:room])
		return len(p), nil
	}
	return c.kept.Write(p)
}

// ReadFrom reads r to its end, as io.Copy asks a writer that can: straight
// into the buffer while there is room, as bytes.Buffer does, into nothing
// afterwards.
//
// Errors: those of r, as they are.
//
// Time: O(n) | Space: O(min(n, maxCapture)), where n is what r yields.
func (c *capture) ReadFrom(r io.Reader) (int64, error) {
	c.limit = io.LimitedReader{R: r, N: int64(maxCapture - c.kept.Len())}
	n, err := c.kept.ReadFrom(&c.limit)
	if err != nil || c.limit.N > 0 {
		return n, err
	}
	rest, err := io.Copy(io.Discard, r)
	c.cut = c.cut || rest > 0
	return n + rest, err
}

// Combined returns both streams as one text for a report: each trimmed,
// joined by a newline and trimmed again.
//
// Time: O(n) | Space: O(n), where n is the size of the output.
func (o Output) Combined() string {
	return strings.TrimSpace(strings.TrimSpace(o.Stdout) + "\n" + strings.TrimSpace(o.Stderr))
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
// names, then call.Env. A later variable wins over an earlier one of the
// same name (os/exec keeps the last).
//
// Time: O(v·r) | Space: O(v), where v is the number of variables and r is
// len(gitEnvRedirects).
func gitEnv(base []string, call Call) []string {
	kept := make([]string, 0, len(base)+8+len(call.Env))
	for _, kv := range base {
		name, _, _ := strings.Cut(kv, "=")
		redirects := slices.ContainsFunc(gitEnvRedirects, func(v string) bool { return strings.EqualFold(name, v) })
		if !redirects && name != "GIT_TERMINAL_PROMPT" {
			kept = append(kept, kv)
		}
	}
	kept = append(kept, "GIT_TERMINAL_PROMPT=0")
	for i, row := range gitExtras {
		if call.Extras&(1<<i) == 0 || (row.unless != "" && envSet(base, row.unless)) {
			continue
		}
		kept = append(kept, row.env...)
	}
	return append(kept, call.Env...)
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

// Run is the one place the git adapter starts git. It runs git with args,
// bound to no repository (git version, git config, git clone), with the
// environment and the settings call names, its output captured and its
// stdin empty: nothing reaches the streams of this process (serve speaks
// its protocol on stdout) and git never waits for a terminal.
//
// Requires: args[0] is the git command, unless call.Label is set.
// Guarantees: the command line is git, the -c settings of call.Extras in
// table order, then args; the environment is gitEnv's, so no exported
// GIT_DIR, GIT_OBJECT_DIRECTORY or kin can point git at another repository;
// git has exited when it returns. The output comes back also with an error,
// each stream up to maxCapture bytes; git is read to its end all the same.
// A process git left behind that keeps its output open does not hold the
// call: gitWaitDelay after git exited, or was killed because ctx ended, the
// runner stops reading and returns what it has, and a git that exited well
// is still a success. With call.Lock, git starts with that file open as its
// descriptor 3, and so does every process it starts; on Windows it does
// not: a process is handed its three streams and no more there, and a lock
// on a file does not pass to a child, so the lock ends with the process
// that took it, whatever git still does.
// Errors: "<label>: <ctx.Err()>", wrapping ctx.Err(), when ctx ended before
// git did (ctx kills git); otherwise gitFailure's "<label>: <cause>:
// <stderr>", with stderr cut as call.Cut says, and marked as cut after
// maxCapture bytes without it: the cause, which
// errors.Unwrap gives, is an *exec.ExitError when git failed, and wraps
// exec.ErrNotFound when there is no git.
// Concurrency: safe from any goroutine: g is a copy of the program, which
// its owner does not change while commands run.
//
// Time: O(g + v) | Space: O(e + v), where g is the work of the git command,
// e the size of its output, at most maxCapture a stream, and v the number
// of variables of the environment it starts from (gitEnv).
func (g Program) Run(ctx context.Context, call Call, args ...string) (Output, error) {
	if call.Label == "" {
		call.Label = "git " + args[0]
	}
	argv := make([]string, 0, len(args)+4)
	for i, row := range gitExtras {
		if call.Extras&(1<<i) == 0 {
			continue
		}
		for _, setting := range row.config {
			argv = append(argv, "-c", setting)
		}
	}
	program := g.Name()
	if call.Found.Program != "" {
		program = call.Found.Program
	}
	cmd := exec.CommandContext(ctx, program, append(argv, args...)...)
	// git is started under the name of the program (Name), whatever path a
	// caller found it at.
	cmd.Args[0] = g.Name()
	cmd.Env = gitEnv(g.Environ(), call)
	// A nil Stdin reads from the null device: git and its helpers can never
	// consume (or block on) the caller's stdin.
	var stdout, stderr capture
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if call.Lock != nil && runtime.GOOS != "windows" {
		cmd.ExtraFiles = []*os.File{call.Lock}
	}
	if cmd.WaitDelay = g.WaitDelay; cmd.WaitDelay == 0 {
		cmd.WaitDelay = gitWaitDelay
	}
	err := cmd.Run()
	if errors.Is(err, exec.ErrWaitDelay) {
		// git itself exited with success; only a process it left behind
		// kept the pipes open past the delay.
		err = nil
	}
	out := Output{Stdout: stdout.kept.String(), Stderr: stderr.kept.String()}
	switch ctxErr := ctx.Err(); {
	case err == nil:
		return out, nil
	case ctxErr != nil:
		return out, fmt.Errorf("%s: %w", call.Label, ctxErr)
	case call.Cut > 0:
		return out, gitFailure(call.Label, err, TruncateOutput(out.Stderr, call.Cut))
	case stderr.cut:
		return out, gitFailure(call.Label, err, strings.TrimSpace(out.Stderr)+truncatedMark)
	default:
		return out, gitFailure(call.Label, err, out.Stderr)
	}
}

// RunIn is Run on exactly one repository, the one at repoPath: git is
// started there (-C <repoPath, made absolute>) and finds the repository
// itself, but may look no further up than that directory
// (GIT_CEILING_DIRECTORIES names its parent), so a repository that encloses
// repoPath is never used in its place; and the environment cannot send git
// elsewhere either (gitEnv).
//
// Requires: as Run. repoPath need not hold a repository: git then fails
// with "not a git repository", and the callers that promise another error
// check first (requireGitDir and requireRepository of package gitrepo).
// Guarantees: the command line is git -C <absolute path> <command>. Git
// discovers the repository in its working directory and therefore decides
// everything discovery decides: whether the repository is bare (one that is
// its own git directory is, so gc writes the bitmap of its pack), where the
// work tree of a checkout is, and whether the repository may be trusted. A
// repository that another user owns is refused ("detected dubious
// ownership", unless safe.directory lists it) before git reads its
// configuration, which names programs git would run (gpg.program,
// gpg.ssh.program, core.sshCommand, core.hooksPath and the hooks
// themselves). A relative repoPath, the blank one included, is resolved
// against the working directory of this process.
// Errors: "<label>: <cause>" when the working directory a relative repoPath
// needs cannot be named; those of Run.
// Concurrency: as Run.
// Why a ceiling and not --git-dir: a git directory given by name is one git
// trusts without looking, so naming it would switch the ownership check off
// and make git obey the configuration of a repository anyone might have
// prepared. The ceiling keeps discovery, and with it the check, while
// taking away the one thing discovery does wrong here, the climb.
//
// Time: see Run, plus the cost of Ceiling when call.Found gives none.
func (g Program) RunIn(ctx context.Context, repoPath string, call Call, args ...string) (Output, error) {
	if call.Label == "" {
		call.Label = "git " + args[0]
	}
	dir, err := filepath.Abs(repoPath)
	if err != nil {
		return Output{}, fmt.Errorf("%s: %w", call.Label, err)
	}
	ceiling := call.Found.Ceiling
	if ceiling == "" {
		ceiling = Ceiling(dir)
	}
	// A slice of its own: the caller's may have room, and is not ours.
	call.Env = append(slices.Clip(call.Env), ceiling)
	return g.Run(ctx, call, append([]string{"-C", dir}, args...)...)
}

// RunRemote runs one of the commands that talk to origin when go-git could
// not (push and fetch in the repository at repoPath, clone with no
// repository, repoPath being empty): Run, or RunIn, with the rows gitRemote
// and gitNoAskpass, so that git starts no gc of its own and nothing
// prompts.
//
// Guarantees: with an empty repoPath git runs in the working directory: a
// clone needs no repository, and a store bound to the blank path has its
// repository opened there by go-git.
// Errors: ctx.Err() itself, before git starts, when ctx has ended by then;
// those of Run and RunIn: "git <command>: <cause>: <stderr>", git's stderr
// whole.
// Concurrency: as Run.
//
// Time: see Run and RunIn.
func (g Program) RunRemote(ctx context.Context, repoPath string, args ...string) (Output, error) {
	if err := ctx.Err(); err != nil {
		return Output{}, err
	}
	call := Call{Extras: gitRemote | gitNoAskpass}
	if repoPath == "" {
		return g.Run(ctx, call, args...)
	}
	return g.RunIn(ctx, repoPath, call, args...)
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

// TruncateOutput trims value and cuts what is left after limit bytes,
// marking the cut with "...(truncated)". The cut may split a multi-byte
// character.
//
// Time: O(n) | Space: O(limit), where n is len(value).
func TruncateOutput(value string, limit int) string {
	value = strings.TrimSpace(value)
	if len(value) <= limit {
		return value
	}
	return value[:limit] + truncatedMark
}

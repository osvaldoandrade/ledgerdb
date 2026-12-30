// Package gitexec starts the git program for the git adapter of LedgerDB
// (internal/infra/gitrepo and the packages beside this one): every git
// process the adapter runs is started here, in one place, by a Program.
//
// What go-git cannot do (gc, repack, prune, fsck, bundles, signed commits,
// the plan commit of a truncate, and fetch, push and clone when go-git
// cannot authenticate) is done by the git program. A process is started in
// the directory of its repository (an absolute -C), with the parent of that
// directory as the ceiling of git's discovery (GIT_CEILING_DIRECTORIES, see
// Ceiling), in an environment without the variables that would point git
// elsewhere (GIT_DIR, GIT_OBJECT_DIRECTORY and their kin), with prompts off
// and its output captured. A hook or a shell that exports GIT_DIR therefore
// cannot make LedgerDB work on another repository, nor can git's discovery
// climb into one that encloses it; and since git still discovers the
// repository itself, it still decides what discovery decides: that a
// repository which is its own git directory is bare, and that one another
// user owns is not to be trusted (safe.directory), before it reads a line
// of its configuration.
//
// # What it needs of the runtime
//
// Nothing. Of the state one process shares between its git stores
// (gitrepo.Runtime) this package owns one part, the Program: the binary and
// the environment git starts from. The runtime holds one, runs its own git
// through it and lends it, by pointer, to the remote side (package remote).
// The package knows no repository handle, no lock and no flush: a call is a
// command line, an environment and a captured output.
//
// # Concurrency
//
// A Program is a value of plain fields, set before its first command and
// only read after; its methods keep nothing, so any number of commands may
// run at once. The tables of the package (gitExtras, gitEnvRedirects) are
// never written.
package gitexec

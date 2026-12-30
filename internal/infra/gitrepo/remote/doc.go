// Package remote is the remote side of the git adapter of LedgerDB
// (internal/infra/gitrepo): what crosses the network to origin, and
// nothing of what a repository does with it.
//
//   - push.go publishes a commit as origin's main, without force, and
//     records it in the remote-tracking ref;
//   - fetch.go brings origin's main into the remote-tracking ref, one fetch
//     of a repository at a time (within a process and, where a directory
//     can be locked, between processes), and flushes the packs it wrote;
//   - clone.go clones with the git program, and gives that clone the refs
//     and configuration of a go-git clone;
//   - auth.go decides which token, if any, goes to which host.
//
// Each goes through go-git first and, when go-git fails in a way the git
// program may not (credentials, host keys, key algorithms: see
// SystemGitMayRecover), again through git, so that the user's credential
// helpers, SSH configuration and agent apply.
//
// Integrating what a fetch brought (the fast-forward of main, the replay
// of local commits, the conflicts) is the store's, in package gitrepo: it
// reads and writes documents, under the handle of the repository. So is
// the clone as a whole (gitrepo.Runtime.Clone), which also writes db.yaml.
//
// # What it needs of the runtime
//
// An Origin is the part of the state one process shares between its git
// stores (gitrepo.Runtime) that belongs to this package: the locks that put
// the fetches of one repository in line. Of the rest of the runtime it is
// lent two things, by pointer, because tests replace them after the runtime
// was made: the git program the fallbacks start (gitexec.Program) and the
// flush primitives (objstore.Ops) a tracking ref moves with. How a fetched
// file is flushed to the device is an argument of FetchMain, the runtime's
// to say.
//
// It takes no handle of the runtime's cache: every operation opens a
// repository of its own (objstore.OpenStableRepo), so that no wait for the
// network holds the handle the local operations of a process share.
//
// # Concurrency
//
// An Origin is safe for concurrent use. Fetches of one repository run one
// at a time and wait for each other, a wait their context ends: those of
// one process on a lock of the origin (lockFetch), those of several on the
// advisory lock of the directory of the packs (lockPackDir), which Windows
// does not have. Pushes and clones take no lock here. The refs they move are moved by compare-and-swap
// (objstore.UpdateRef) or by go-git, whose in-place rewrite of the tracking
// ref the readers of that ref retry.
package remote

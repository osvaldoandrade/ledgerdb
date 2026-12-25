package cli

import (
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/schema"
)

// process is what the invocations of one CLI process share: the git runtime
// (repository handles, background compaction, fetch locks, git version) and
// the cache of compiled schemas. Its owner creates it with newProcess and
// closes its runtime once the invocations that use it ended: executeArgs
// owns the process of one invocation, and serve hands the one it runs in to
// the requests it runs in-process, so they share it as one process does.
//
// Interim wiring: work package S4 replaces it with the composition root.
type process struct {
	git     *gitrepo.Runtime
	schemas *schema.Cache
}

// newProcess returns a process with a new git runtime and an empty schema
// cache.
//
// Time: O(1) | Space: O(1).
func newProcess() *process {
	return &process{git: gitrepo.NewRuntime(), schemas: schema.NewCache()}
}

// processKey is the key of the context value through which an invocation
// hands its process to the commands of its tree.
type processKey struct{}

// process returns the process the commands of o's tree run in, and keeps it
// for the next call: the one in the context the tree runs with, which
// runInvocation puts there and a REPL line inherits from the repl command,
// else a process of the tree's own.
//
// The process travels in the context because a REPL line builds its tree
// with newRootCmd() and hands it nothing else (cmd_repl.go); work package S4
// passes it explicitly. A tree runs without one when a test executes it
// directly: nobody closes that process, so its handles close their pack
// files whenever an operation releases them.
//
// Concurrency: a tree runs one command at a time, from one goroutine.
func (o *RootOptions) process() *process {
	if o.proc != nil {
		return o.proc
	}
	if p, ok := o.root.Context().Value(processKey{}).(*process); ok {
		o.proc = p
		return p
	}
	o.proc = newProcess()
	o.proc.git.SetClosePackFilesWhenIdle(true)
	return o.proc
}

// newGitStore builds the git store from the root options, on the git runtime
// of their process, so that every store of the process shares its
// repository handles. The durability value (--durability /
// LEDGERDB_DURABILITY) is validated by the store when a command writes:
// anything but "full", "ordered" or "relaxed" fails with
// domain.ErrInvalidDurability before the repository is touched.
func newGitStore(opts *RootOptions) *gitrepo.Store {
	return opts.process().git.NewStore(gitrepo.StoreOptions{
		SignCommits: opts.SignCommits,
		SignKey:     opts.SignKey,
		HistoryMode: opts.HistoryMode,
		Durability:  domain.Durability(opts.Durability),
	})
}

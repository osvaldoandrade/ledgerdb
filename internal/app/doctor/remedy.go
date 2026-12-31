package doctor

import "fmt"

// Remedy names what an operator can do about a check, as a code a program
// can act on without reading the message. The message of the check ends
// with, or holds, the hint of its remedy (Hint). RemedyNone is the remedy
// of a check that is ok, and of one that has no command to suggest.
type Remedy string

// The remedies. They are codes, so they never change; remedyHints words
// each one.
const (
	RemedyNone Remedy = ""
	// RemedyMaintenanceRun: pack the object database.
	RemedyMaintenanceRun Remedy = "maintenance_run"
	// RemedyRepairManifest: write db.yaml from the format of the documents.
	RemedyRepairManifest Remedy = "repair_manifest"
	// RemedyRemoveStaleLocks: delete the lock files a crashed git left.
	RemedyRemoveStaleLocks Remedy = "remove_stale_locks"
	// RemedyDisableGCAuto: keep git from collecting garbage on its own.
	RemedyDisableGCAuto Remedy = "disable_gc_auto"
	// RemedySync: bring main and its remote together.
	RemedySync Remedy = "sync"
	// RemedySyncResolve: sync a diverged amend repository, choosing a side.
	RemedySyncResolve Remedy = "sync_resolve"
	// RemedyAppendMode: write in append mode a repository that syncs.
	RemedyAppendMode Remedy = "append_mode"
	// RemedyIndexSync: bring the sidecar up to date with main.
	RemedyIndexSync Remedy = "index_sync"
	// RemedyIndexRebuild: build the sidecar again from nothing.
	RemedyIndexRebuild Remedy = "index_rebuild"
	// RemedyIndexSyncRebuild: let an index sync build the sidecar again.
	RemedyIndexSyncRebuild Remedy = "index_sync_rebuild"
)

// remedyHints words every remedy for an operator: the one place of the
// package that names commands of the ledgerdb and git CLIs. The messages of
// the checks are built from it (advise), so the text of a hint is part of
// the messages the characterization tests pin. Read-only.
var remedyHints = [...]struct {
	remedy Remedy
	hint   string
}{
	{RemedyMaintenanceRun, "run `ledgerdb maintenance run`"},
	{RemedyRepairManifest, "run `ledgerdb repair manifest`"},
	{RemedyRemoveStaleLocks, "remove them if no git process is running"},
	{RemedyDisableGCAuto, "run `git config gc.auto 0`"},
	{RemedySync, "run `ledgerdb sync`"},
	{RemedySyncResolve, "resolve with `ledgerdb sync --on-conflict theirs|ours`"},
	{RemedyAppendMode, "use append mode for a repository that syncs"},
	{RemedyIndexSync, "run `ledgerdb index sync`"},
	{RemedyIndexRebuild, "rebuild it"},
	{RemedyIndexSyncRebuild, "rebuild it with `ledgerdb index sync`"},
}

// Hint returns the words of remedyHints for r, which tell an operator what
// to do; "" for RemedyNone and for a code the table does not have.
//
// Concurrency: pure; safe from any goroutine.
//
// Time: O(h) | Space: O(1), where h is the number of rows of remedyHints.
func (r Remedy) Hint() string {
	for _, row := range remedyHints {
		if row.remedy == r {
			return row.hint
		}
	}
	return ""
}

// advise returns the check name at status that asks for remedy. Its message
// is format, a fmt format whose last verb, a %s, is the place of the hint of
// remedy; args are the values of the verbs before it, so that no value of a
// message is ever read as a format. Concurrency: pure.
//
// Time: O(m) | Space: O(m), where m is the length of the message.
func advise(name string, status Status, remedy Remedy, format string, args ...any) Check {
	return Check{name, status, fmt.Sprintf(format, append(args, remedy.Hint())...), remedy}
}

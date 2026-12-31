// Package cli is the driving adapter of LedgerDB: the ledgerdb command line,
// built on cobra. It turns the arguments of an invocation into calls of the
// use cases of internal/app, and their results into the text or JSON a
// command prints and the exit code it ends with.
//
// An invocation (Execute) builds a fresh command tree on the Deps it is
// given, from the table of commands of CommandTree. The pre-run of the root
// configures logging, resolves --repo once into the Config of the tree and
// loads the manifest of that repository into it; the command asks Deps for
// its use case, bound to that repository and configured with that Config,
// runs it and writes its output: text, styled on a terminal (renderer), or
// JSON with --json. An error is classified by NormalizeError into an exit
// code and a kind, and written to stderr as a line of text or a JSON object.
//
// Two commands run other commands in their own process: serve answers
// requests sent as JSON Lines on stdin, and repl runs one line of commands at
// a time. Each request or line is an invocation of its own (runInvocation):
// a fresh command tree on the Deps of the process, so all of them share its
// repository handles, compaction and schema cache, and every root flag the
// process was started with applies to each of them unless it sets its own.
//
// An invocation carries what it reads of its process: its arguments, its
// streams and its environment (invocation.Env, os.Getenv for the invocation
// of a process), which the defaults of the global flags and the colour of
// the output come from, and which a request of serve or a line of the REPL
// gets from the invocation that runs it. The working directory is the
// process's: the paths a command resolves (--repo, a schema file, the
// repository and the sidecar of serve) go through filepath.Abs, and the
// paths it hands on as given are opened against it by the adapters and by
// git.
//
// Layering: the package names no driven adapter. It imports the domain, the
// use cases, buildinfo, cobra and pflag; the composition root, internal/wire,
// implements Deps, and pkg/ledgerdb hands it to Execute. internal/archtest
// enforces the rule.
//
// Errors: what a caller sees is pinned by the characterization tests and the
// CLI reference: the exit codes (ExitInternal, ExitInvalid, ExitNotFound,
// ExitConflict), the kinds, and the texts and JSON of every error.
//
// Concurrency: one Execute at a time per process: the invocation it runs
// installs the default logger of the process, once (RootOptions.logging).
// The invocations a command runs inside it (the requests of serve, the lines
// of a REPL) get their logger, their streams and their environment
// explicitly, and touch neither the default logger nor the standard streams
// of the process. A command tree belongs to the goroutine that runs it, and
// so does every function that takes one of its commands or its RootOptions;
// a function that takes neither shares no state, unless its comment says
// what it shares.
package cli

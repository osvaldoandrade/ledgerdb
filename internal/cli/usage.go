package cli

import (
	"errors"
	"strconv"
	"strings"

	"github.com/spf13/cobra"
)

// usageError marks a mistake in how a command was invoked, which the CLI
// reports as a validation error (exit 2): a flag cobra could not parse (an
// unknown flag, a value that does not parse, a flag without its value), a log
// level or format that does not exist, a JSON input given twice or not at
// all. err is the mistake as the user reads it.
//
// Guarantees: its text is err's, and errors.Is and errors.As see err through
// it, so marking an error changes its exit code and nothing else.
// Why a type of its own: cobra's flag errors have no type to match, and the
// mistakes the CLI finds itself belong to no use case, so no sentinel of
// errorClasses names them; NormalizeError still has to tell them from
// internal failures.
type usageError struct{ err error }

// Error returns the text of the mistake, unchanged.
func (e usageError) Error() string { return e.err.Error() }

// Unwrap returns the mistake, for errors.Is and errors.As.
func (e usageError) Unwrap() error { return e.err }

// markUsageError is the flag error function of the root command, which every
// subcommand inherits (cobra walks up to it): it returns err, the error of a
// flag cobra could not parse, marked as a usage error.
func markUsageError(_ *cobra.Command, err error) error {
	return usageError{err: err}
}

// cobraUsageErrors recognise the errors cobra returns before a command runs,
// which have no type of their own, by their text: it starts with prefix,
// contains contains and ends with suffix ("" matches any text). The texts are
// cobra's (args.go and flag_groups.go of github.com/spf13/cobra, Command.Find
// and Command.ValidateRequiredFlags); TestUsageErrorsAreValidationErrors runs
// each case through the real command tree, so a cobra update that rewords
// one fails it.
//
// Invariants: never written. An array of constants, so the linker lays it
// out and nothing runs for it at start-up.
var cobraUsageErrors = [...]struct{ prefix, contains, suffix string }{
	// A subcommand that does not exist (cobra for the root, groupArgs below
	// it), or an argument to a command that takes none (noArgs).
	{"unknown command ", "", ""},
	// cobra.ExactArgs, cobra.MaximumNArgs, cobra.RangeArgs.
	{"accepts ", " arg(s), received ", ""},
	// cobra.MinimumNArgs.
	{"requires at least ", " arg(s), only received ", ""},
	// Command.MarkFlagRequired.
	{"required flag(s) ", "", " not set"},
	// MarkFlagsRequiredTogether and MarkFlagsMutuallyExclusive, then
	// MarkFlagsOneRequired.
	{"if any flags in the group [", "", ""},
	{"at least one of the flags in the group [", "", ""},
}

// isUsageError reports whether err, not nil, is an invocation mistake: an
// error marked as usageError, or one of the errors cobra returns before a
// command runs (cobraUsageErrors).
//
// Concurrency: pure; safe from any goroutine.
//
// Time: O(w + p·m) | Space: O(1), where w is the depth of err's wrapping, p
// the number of patterns and m the length of err's text.
func isUsageError(err error) bool {
	var usage usageError
	if errors.As(err, &usage) {
		return true
	}
	msg := err.Error()
	for _, p := range cobraUsageErrors {
		if strings.HasPrefix(msg, p.prefix) && strings.Contains(msg, p.contains) && strings.HasSuffix(msg, p.suffix) {
			return true
		}
	}
	return false
}

// argsRequestJSON reports whether args turn --json on, read as flag parsing
// reads them: "--json", or "--json=<value>" with a value strconv.ParseBool
// knows (any other value leaves the setting as it was), the last occurrence
// winning and nothing after "--" counting. The executor asks it when cobra
// stopped before it set --json (an unknown command, or a flag error ahead of
// --json), so that the error still comes out as JSON.
//
// Concurrency: pure; safe from any goroutine.
//
// Time: O(n) | Space: O(1), where n is len(args).
func argsRequestJSON(args []string) bool {
	asJSON := false
	for _, arg := range args {
		if arg == "--" {
			break
		}
		if arg == "--json" {
			asJSON = true
			continue
		}
		if value, ok := strings.CutPrefix(arg, "--json="); ok {
			if b, err := strconv.ParseBool(value); err == nil {
				asJSON = b
			}
		}
	}
	return asJSON
}

package cli

import (
	"errors"
	"strconv"
	"strings"

	"github.com/spf13/cobra"
)

// usageError marks an invocation cobra refused before the command ran,
// which the CLI reports as a validation error (exit 2): a flag it could not
// parse (an unknown flag, a value that does not parse, a flag without its
// value), a command that does not exist, an argument too many or too few, a
// required flag left out. err is the mistake as the user reads it.
//
// Guarantees: its text is err's, and errors.Is and errors.As see err through
// it, so marking an error changes its exit code and nothing else.
// Why a type of its own: cobra's errors have no type to match, so no
// sentinel of errorClasses names them; NormalizeError still has to tell
// them from internal failures, and the executor has to know that --json may
// not have been read yet (exitCodeFor). Each one is marked where it arises:
// by the flag error function of the tree (markUsageError), by the argument
// checks of the commands (noArgs, groupArgs, oneArg, twoArgs, oneOrTwoArgs)
// and by the check of required flags (requireFlags); what cobra raises with
// no code of the CLI in between is marked by the executor (refusedByCobra).
// A mistake a command finds in its flags once they are parsed is a
// validationError instead.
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

// asUsageError returns err marked as a usage error, and nil for nil.
func asUsageError(err error) error {
	if err == nil {
		return nil
	}
	return usageError{err: err}
}

// isUsageError reports whether err is, or wraps, an error marked as an
// invocation mistake (usageError).
//
// Concurrency: pure; safe from any goroutine.
//
// Time: O(w) | Space: O(1), where w is the depth of err's wrapping.
func isUsageError(err error) bool {
	var usage usageError
	return errors.As(err, &usage)
}

// oneArg is the Args of a command that takes exactly one argument: cobra's
// check and its error ("accepts 1 arg(s), received <n>"), marked as a usage
// error.
func oneArg(cmd *cobra.Command, args []string) error {
	return asUsageError(cobra.ExactArgs(1)(cmd, args))
}

// twoArgs is oneArg for a command that takes exactly two arguments.
func twoArgs(cmd *cobra.Command, args []string) error {
	return asUsageError(cobra.ExactArgs(2)(cmd, args))
}

// oneOrTwoArgs is the Args of a command whose second argument is optional:
// cobra's check and its error ("accepts between 1 and 2 arg(s), received
// <n>"), marked as a usage error.
func oneOrTwoArgs(cmd *cobra.Command, args []string) error {
	return asUsageError(cobra.RangeArgs(1, 2)(cmd, args))
}

// requireFlags is the PreRunE of the commands that declare a required flag
// or flags that go together: it runs the two checks cobra runs right after
// it, in cobra's order, and marks what they refuse as a usage error.
//
// Errors: cobra's, marked: that of a required flag that is not set, and
// that of a group of flags of which only some are set.
// Why the checks run here, and then again in cobra: cobra returns their
// errors with no type and no hook, between the pre-run of a command and its
// RunE; running them one step earlier is the only place where the CLI can
// mark them, and keeps their order after the pre-run (a repository that
// cannot be loaded is still reported first).
//
// Time: O(f·log f) | Space: O(f), where f is the number of flags of cmd,
// which pflag sorts by name the first time it lists them.
func requireFlags(cmd *cobra.Command, _ []string) error {
	if err := cmd.ValidateRequiredFlags(); err != nil {
		return usageError{err: err}
	}
	return asUsageError(cmd.ValidateFlagGroups())
}

// refusedByCobra reports whether err, which cobra returned for cmd and no
// code of the CLI marked, is cobra's own refusal of the invocation: it found
// no command for the arguments (it stops before it parses a flag: an unknown
// command of the root), or the arguments do not suit the command it found
// (the commands cobra adds itself, completion and its shells, check theirs
// with cobra's functions).
//
// Requires: err is not nil, and cmd is the command cobra returned with it.
// Guarantees: false for an error a pre-run or a command returned: cobra
// checks the arguments before it calls either, so they suit the command
// whenever one of them ran.
// Why cobra is asked again instead of reading the text of err: its errors
// have no type, and their wording is cobra's to change.
//
// Time: O(a) | Space: O(1), where a is the number of arguments, plus the
// argument check of cmd.
func refusedByCobra(cmd *cobra.Command, err error) bool {
	if isUsageError(err) {
		return false
	}
	flags := cmd.Flags()
	return !flags.Parsed() || cmd.ValidateArgs(flags.Args()) != nil
}

// argsRequestJSON reports whether args turn --json on, read as flag parsing
// reads them: "--json", or "--json=<value>" with a value strconv.ParseBool
// knows (any other value leaves the setting as it was), the last occurrence
// winning and nothing after "--" counting. The executor asks it when cobra
// stopped before it set --json (an unknown command, or a flag error ahead of
// --json), so that the error still comes out as JSON, and serve for the
// error of a request that panicked.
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

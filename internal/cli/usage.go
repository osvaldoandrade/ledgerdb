package cli

import (
	"errors"
	"strconv"
	"strings"

	"github.com/spf13/cobra"
)

// usageError marks a mistake in how a command was invoked: an unknown flag, a
// flag value that does not parse, a flag without its value. The root command
// installs markUsageError as its flag error function, and subcommands inherit
// it.
type usageError struct{ err error }

func (e usageError) Error() string { return e.err.Error() }

func (e usageError) Unwrap() error { return e.err }

func markUsageError(_ *cobra.Command, err error) error {
	return usageError{err: err}
}

// isUsageError reports whether err is an invocation mistake: a flag error
// marked by markUsageError, or one of the errors cobra returns before a
// command runs, which have no type of their own. The texts are cobra's
// (args.go and flag_groups.go of github.com/spf13/cobra, and Command.Find and
// ValidateRequiredFlags); TestUsageErrorsAreValidationErrors runs each case
// through the real command tree, so a cobra update that rewords one fails it.
func isUsageError(err error) bool {
	var usage usageError
	if errors.As(err, &usage) {
		return true
	}
	msg := err.Error()
	switch {
	case strings.HasPrefix(msg, "unknown command "):
		// A subcommand that does not exist (cobra for the root, groupArgs
		// below it), or an argument to a command that takes none (noArgs).
		return true
	case strings.HasPrefix(msg, "accepts ") && strings.Contains(msg, " arg(s), received "):
		// cobra.ExactArgs, cobra.MaximumNArgs, cobra.RangeArgs.
		return true
	case strings.HasPrefix(msg, "requires at least ") && strings.Contains(msg, " arg(s), only received "):
		// cobra.MinimumNArgs.
		return true
	case strings.HasPrefix(msg, "required flag(s) ") && strings.HasSuffix(msg, " not set"):
		return true
	case strings.HasPrefix(msg, "if any flags in the group ["),
		strings.HasPrefix(msg, "at least one of the flags in the group ["):
		// MarkFlagsRequiredTogether, MarkFlagsMutuallyExclusive,
		// MarkFlagsOneRequired.
		return true
	}
	return false
}

// argsRequestJSON reports whether args turn on --json. The executor asks it
// when cobra failed before parsing the flags (an unknown command) or while
// parsing them, so that the error still comes out as JSON. Like flag parsing,
// it stops at "--", and the last occurrence wins.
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

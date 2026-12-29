package domain

import (
	"errors"
	"fmt"
	"reflect"
	"testing"
)

// TestSyncSentinelTexts pins the text of six errors of errors.go, and that
// they are distinct values: the four of a sync, ErrHeadChanged,
// ErrSyncConflict, ErrRemoteChanged and ErrInvalidConflictPolicy, and the
// two that the document and collection use cases return, ErrDocNotFound and
// ErrInvalidCollectionName, which moved here from those use cases with their
// texts (ErrInvalidCollectionName replaces the two errors of that text, one
// of the document use cases and one of the collection use case). The CLI
// prints the texts and maps the values to exit codes, and the SDK hands them
// to its callers (ErrDocNotFound as its ErrNotFound), so a refactor that
// reworded one or made two of them match would change what a script that
// drives `ledgerdb` sees. The other sentinels of errors.go (ErrRefChanged,
// ErrRepoBusy, ErrFormatAmbiguous, ErrInvalidPrune, ErrInvalidSQL) are pinned
// by the tests of the adapters that return them, and ErrRepoPathRequired by
// TestErrRepoPathRequiredText.
//
// Time: O(n²) | Space: O(1), where n is the number of errors in the table.
func TestSyncSentinelTexts(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{"ErrHeadChanged", ErrHeadChanged, "stream head changed"},
		{"ErrSyncConflict", ErrSyncConflict, "remote ahead; sync required"},
		{"ErrRemoteChanged", ErrRemoteChanged, "remote changed during sync; retry"},
		{"ErrInvalidConflictPolicy", ErrInvalidConflictPolicy, "invalid conflict policy (use fail, theirs or ours)"},
		{"ErrDocNotFound", ErrDocNotFound, "document not found"},
		{"ErrInvalidCollectionName", ErrInvalidCollectionName, "invalid collection name"},
	}
	for i, tc := range tests {
		if got := tc.err.Error(); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.name, got, tc.want)
		}
		for j, other := range tests {
			if i != j && errors.Is(tc.err, other.err) {
				t.Errorf("%s matches %s", tc.name, other.name)
			}
		}
	}
}

// TestErrRepoPathRequiredText pins the text of the error for a missing
// repository path. Every use case returns it for a blank path, and the CLI
// prints it (`ledgerdb init --repo ""` ends with "repo path is required") and
// picks the exit code by matching the value with errors.Is. A refactor that
// reworded it, or replaced it by an error of another package, would change
// the output and the exit code. (Moved here, with the sentinel, from the
// removed internal/app/paths.)
func TestErrRepoPathRequiredText(t *testing.T) {
	if got, want := ErrRepoPathRequired.Error(), "repo path is required"; got != want {
		t.Fatalf("ErrRepoPathRequired = %q, want %q", got, want)
	}
}

// TestRequireRepoPathRejectsBlank pins the check a use case makes of the path
// it is bound to: an empty path, and one made only of white space (Unicode
// spaces included, as strings.TrimSpace defines them), gives
// ErrRepoPathRequired itself, not a wrapper; any other path passes, whether
// or not it is absolute, since the driver resolved it. A refactor that let a
// blank path through would make a use case work on the working directory, or
// on nothing, instead of failing. (The blank half of the test of the removed
// internal/app/paths; the other half, that a driver never resolves a blank
// path, is pinned in internal/cli.)
func TestRequireRepoPathRejectsBlank(t *testing.T) {
	for _, in := range []string{"", " ", "   ", "\t", "\n", " \t\r\n ", "\u00a0", "\u3000"} {
		err := RequireRepoPath(in)
		if err != ErrRepoPathRequired {
			t.Errorf("RequireRepoPath(%q) = %v, want ErrRepoPathRequired itself", in, err)
		}
		if !errors.Is(err, ErrRepoPathRequired) {
			t.Errorf("RequireRepoPath(%q): errors.Is(err, ErrRepoPathRequired) = false", in)
		}
	}
	for _, in := range []string{"/abs/repo", "repo", ".", " repo ", "~", "/"} {
		if err := RequireRepoPath(in); err != nil {
			t.Errorf("RequireRepoPath(%q) = %v, want nil", in, err)
		}
	}
}

// TestSyncConflictLabel pins the short name of a conflict: "collection/doc"
// when both are known, the stream path otherwise, even when one of the two is
// set, and "" when nothing is. The label goes into the sync error and the
// CLI output, so a refactor that preferred the stream, or printed a half
// known pair, would change both.
func TestSyncConflictLabel(t *testing.T) {
	tests := []struct {
		name     string
		conflict SyncConflict
		want     string
	}{
		{"collection, document and stream", SyncConflict{Collection: "users", DocID: "u1", Stream: "users/ab/cd/DOC_x"}, "users/u1"},
		{"collection and document", SyncConflict{Collection: "users", DocID: "u1"}, "users/u1"},
		{"a document id with a slash", SyncConflict{Collection: "users", DocID: "a/b"}, "users/a/b"},
		{"only the stream", SyncConflict{Stream: "db.yaml"}, "db.yaml"},
		{"collection without document", SyncConflict{Collection: "users", Stream: "users/ab/cd/DOC_x"}, "users/ab/cd/DOC_x"},
		{"document without collection", SyncConflict{DocID: "u1", Stream: "users/ab/cd/DOC_x"}, "users/ab/cd/DOC_x"},
		{"collection alone", SyncConflict{Collection: "users"}, ""},
		{"nothing", SyncConflict{}, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.conflict.Label(); got != tc.want {
				t.Fatalf("Label() = %q, want %q", got, tc.want)
			}
		})
	}
}

// The parts of the sync conflict message, as the user reads them.
const (
	conflictRef      = "refs/ledgerdb/conflicts/20261225T074700Z"
	conflictRefPart  = "; local commits preserved at " + conflictRef
	conflictResolve  = "; resolve with `ledgerdb sync --on-conflict theirs|ours`"
	conflictAmendTip = "; history mode amend makes commits without parent, so every update of a document the remote already has conflicts: use append mode for a repository that syncs"
)

// userConflicts returns n conflicts, users/u1 to users/u<n>, each with the
// stream path the sync always sets; a new slice on every call, so a test can
// compare the conflicts of an error with a fresh copy.
//
// Time: O(n) | Space: O(n).
func userConflicts(n int) []SyncConflict {
	conflicts := make([]SyncConflict, n)
	for i := range conflicts {
		conflicts[i] = SyncConflict{
			Collection: "users",
			DocID:      fmt.Sprintf("u%d", i+1),
			Stream:     fmt.Sprintf("users/00/%02d/DOC_%d", i+1, i+1),
		}
	}
	return conflicts
}

// TestSyncConflictErrorText pins the whole message of a sync that stopped on
// conflicts, for 0, 1, 5, 6 and 7 conflicts, with and without the ref that
// preserves the local commits and with and without the amend mode hint. The
// count is the real number of conflicts, at most five labels are listed and
// the rest is summed up as "and N more", the list is left out when there is
// no conflict, and the parts come in a fixed order: count, labels, ref, how
// to resolve, amend hint. The local and remote heads are not part of the
// text. This is the message `ledgerdb sync` ends with, so any rewording,
// another limit or another order in a refactor changes what users and their
// scripts read.
func TestSyncConflictErrorText(t *testing.T) {
	heads := []struct {
		n    int
		want string
	}{
		{0, "sync conflict: 0 document(s) changed both locally and remotely"},
		{1, "sync conflict: 1 document(s) changed both locally and remotely (users/u1)"},
		{5, "sync conflict: 5 document(s) changed both locally and remotely (users/u1, users/u2, users/u3, users/u4, users/u5)"},
		{6, "sync conflict: 6 document(s) changed both locally and remotely (users/u1, users/u2, users/u3, users/u4, users/u5, and 1 more)"},
		{7, "sync conflict: 7 document(s) changed both locally and remotely (users/u1, users/u2, users/u3, users/u4, users/u5, and 2 more)"},
	}
	variants := []struct {
		name  string
		ref   string
		amend bool
		tail  string
	}{
		{"plain", "", false, conflictResolve},
		{"with ref", conflictRef, false, conflictRefPart + conflictResolve},
		{"amend mode", "", true, conflictResolve + conflictAmendTip},
		{"with ref, amend mode", conflictRef, true, conflictRefPart + conflictResolve + conflictAmendTip},
	}
	for _, head := range heads {
		for _, variant := range variants {
			t.Run(fmt.Sprintf("%d conflicts, %s", head.n, variant.name), func(t *testing.T) {
				err := &SyncConflictError{
					Conflicts:  userConflicts(head.n),
					Ref:        variant.ref,
					LocalHead:  "1111111111111111111111111111111111111111",
					RemoteHead: "2222222222222222222222222222222222222222",
					AmendMode:  variant.amend,
				}
				want := head.want + variant.tail
				if got := err.Error(); got != want {
					t.Fatalf("Error() =\n%s\nwant\n%s", got, want)
				}
				withoutHeads := &SyncConflictError{Conflicts: err.Conflicts, Ref: err.Ref, AmendMode: err.AmendMode}
				if got := withoutHeads.Error(); got != want {
					t.Fatalf("without heads Error() =\n%s\nwant\n%s", got, want)
				}
			})
		}
	}

	// One message written out in full, so that a mistake in the parts above
	// cannot hide a change.
	full := &SyncConflictError{Conflicts: userConflicts(6), Ref: conflictRef, AmendMode: true}
	const wantFull = "sync conflict: 6 document(s) changed both locally and remotely (users/u1, users/u2, users/u3, users/u4, users/u5, and 1 more); local commits preserved at refs/ledgerdb/conflicts/20261225T074700Z; resolve with `ledgerdb sync --on-conflict theirs|ours`; history mode amend makes commits without parent, so every update of a document the remote already has conflicts: use append mode for a repository that syncs"
	if got := full.Error(); got != wantFull {
		t.Fatalf("Error() =\n%s\nwant\n%s", got, wantFull)
	}
}

// TestSyncConflictErrorTextWithoutLabels pins the message for conflicts whose
// label is empty or is a stream path: the labels are listed as they are, so
// conflicts without a label leave empty items in the list, "(, , db.yaml)".
// A nil and an empty conflict list read the same. The empty items look like a
// flaw of the message, not a contract, but they are what the code prints, so
// they are pinned; a refactor that skipped empty labels would change the
// text.
func TestSyncConflictErrorTextWithoutLabels(t *testing.T) {
	tests := []struct {
		name      string
		conflicts []SyncConflict
		want      string
	}{
		{"nil conflicts", nil, "sync conflict: 0 document(s) changed both locally and remotely" + conflictResolve},
		{"empty conflicts", []SyncConflict{}, "sync conflict: 0 document(s) changed both locally and remotely" + conflictResolve},
		{"one conflict without label", []SyncConflict{{}}, "sync conflict: 1 document(s) changed both locally and remotely ()" + conflictResolve},
		{
			"labels of every kind",
			[]SyncConflict{{}, {Collection: "users"}, {Stream: "db.yaml"}, {Collection: "users", DocID: "u1"}},
			"sync conflict: 4 document(s) changed both locally and remotely (, , db.yaml, users/u1)" + conflictResolve,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := &SyncConflictError{Conflicts: tc.conflicts}
			if got := err.Error(); got != tc.want {
				t.Fatalf("Error() =\n%s\nwant\n%s", got, tc.want)
			}
		})
	}
}

// TestSyncConflictErrorMatchesErrSyncConflict pins how the error is
// classified: Unwrap returns ErrSyncConflict, so errors.Is matches it through
// any wrapping, errors.As gives the error back with its conflicts, and it
// matches none of the other sentinels. Building the message does not touch
// the conflict list. The CLI picks the exit code and the SDK its error value
// from this, so a refactor that dropped Unwrap, or turned the type into a
// value that errors.As no longer finds, would misreport every conflict.
func TestSyncConflictErrorMatchesErrSyncConflict(t *testing.T) {
	conflicts := userConflicts(7)
	conflictErr := &SyncConflictError{Conflicts: conflicts, Ref: conflictRef}

	if got := conflictErr.Unwrap(); got != ErrSyncConflict {
		t.Fatalf("Unwrap() = %v, want ErrSyncConflict", got)
	}
	err := fmt.Errorf("sync origin: %w", conflictErr)
	if !errors.Is(err, ErrSyncConflict) {
		t.Errorf("errors.Is(err, ErrSyncConflict) = false")
	}
	for _, other := range []error{ErrRemoteChanged, ErrHeadChanged, ErrInvalidConflictPolicy} {
		if errors.Is(err, other) {
			t.Errorf("errors.Is(err, %q) = true", other)
		}
	}
	var found *SyncConflictError
	if !errors.As(err, &found) {
		t.Fatalf("errors.As did not find the *SyncConflictError")
	}
	if found != conflictErr {
		t.Errorf("errors.As found %p, want %p", found, conflictErr)
	}

	_ = conflictErr.Error()
	if !reflect.DeepEqual(conflicts, userConflicts(7)) {
		t.Errorf("Error() changed the conflict list: %+v", conflicts)
	}
	if len(conflictErr.Conflicts) != 7 {
		t.Errorf("Error() left %d conflicts, want 7", len(conflictErr.Conflicts))
	}
}

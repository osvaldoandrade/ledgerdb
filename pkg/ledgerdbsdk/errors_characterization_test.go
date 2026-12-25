package ledgerdbsdk

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// TestExportedErrorsHaveTheseTexts pins the message of every exported error
// variable and that no two of them match each other with errors.Is.
//
// Five of them are the errors of inner layers under an SDK name
// (ErrSchemaViolation, ErrInvalidJSON and ErrInvalidPatch are the document
// use cases', ErrHeadChanged and ErrFormatAmbiguous the domain's) and carry
// no "ledgerdb-sdk: " prefix. A sentinel that is redefined, merged with
// another or given a new text, in the SDK or in the layer it comes from,
// changes what callers log and what errors.Is answers.
func TestExportedErrorsHaveTheseTexts(t *testing.T) {
	// texts is the text of every exported error variable.
	texts := map[string]string{
		"ErrRepoPathRequired":      "ledgerdb-sdk: repo path required",
		"ErrIndexNotOpen":          "ledgerdb-sdk: index database is not open",
		"ErrWatchRunning":          "ledgerdb-sdk: index watch already running",
		"ErrNotFound":              "ledgerdb-sdk: document not found",
		"ErrManifestMismatch":      "ledgerdb-sdk: config does not match repository manifest",
		"ErrInvalidCursor":         "ledgerdb-sdk: invalid cursor",
		"ErrMissingOrderBy":        "ledgerdb-sdk: paginated query must include ORDER BY",
		"ErrSyncConflict":          "ledgerdb-sdk: sync conflict",
		"ErrRemoteChanged":         "ledgerdb-sdk: remote changed during sync",
		"ErrInvalidConflictPolicy": "ledgerdb-sdk: invalid conflict policy",
		"ErrFsckFailed":            "ledgerdb-sdk: git fsck reported problems",
		"ErrSchemaViolation":       "document violates collection schema",
		"ErrInvalidJSON":           "invalid JSON",
		"ErrInvalidPatch":          "invalid patch",
		"ErrHeadChanged":           "stream head changed",
		"ErrFormatAmbiguous":       "stream format is ambiguous",
	}
	variables := charAPIVariables()
	var names []string
	for name := range variables {
		names = append(names, name)
	}
	sort.Strings(names)
	if len(texts) != len(names) {
		t.Fatalf("the text table has %d entries for %d exported variables (%v)", len(texts), len(names), names)
	}

	sentinels := map[string]error{}
	for _, name := range names {
		pointer, ok := variables[name].(*error)
		if !ok {
			t.Fatalf("%s is a %s, not an error variable: pin it elsewhere", name, reflect.TypeOf(variables[name]).Elem())
		}
		want, ok := texts[name]
		if !ok {
			t.Fatalf("no expected text for %s", name)
		}
		if got := (*pointer).Error(); got != want {
			t.Errorf("%s.Error() = %q, want %q", name, got, want)
		}
		sentinels[name] = *pointer
	}
	for _, a := range names {
		for _, b := range names {
			if a != b && errors.Is(sentinels[a], sentinels[b]) {
				t.Errorf("errors.Is(%s, %s) is true: the two sentinels must stay distinct", a, b)
			}
		}
	}
}

// TestHeadChangedMatchesTheWritePathError pins that the error the write path
// returns when a write loses a race (the domain's "stream head changed")
// matches the exported ErrHeadChanged, plain or wrapped.
//
// The race cannot be staged through the client (both the check and the write
// happen inside one call), so this is the only pin of that mapping.
// ErrHeadChanged is domain.ErrHeadChanged under the SDK's name: if it became
// an error of its own, callers' retry loops would stop recognising the
// failure.
func TestHeadChangedMatchesTheWritePathError(t *testing.T) {
	// The order is deliberate: the first argument is the error the write path
	// returns, the second the SDK's sentinel that callers match against.
	if !errors.Is(domain.ErrHeadChanged, ErrHeadChanged) { //nolint:staticcheck // SA1032: see the comment above
		t.Fatal("domain.ErrHeadChanged must match ledgerdbsdk.ErrHeadChanged")
	}
	wrapped := fmt.Errorf("put users/u1: %w", domain.ErrHeadChanged)
	if !errors.Is(wrapped, ErrHeadChanged) {
		t.Fatal("a wrapped domain.ErrHeadChanged must match ledgerdbsdk.ErrHeadChanged")
	}
	if got := mapDocErr(wrapped); got != wrapped {
		t.Fatalf("the document error mapping must return a head-changed error as it is, got %v", got)
	}
}

// TestSyncErrorsMapToExportedErrors pins how a failure of the git adapter's
// sync becomes an SDK error: a list of conflicts becomes *SyncConflictError
// (same conflicts, ref and heads; message "ledgerdb-sdk: " + the cause's;
// matches ErrSyncConflict; unwraps to the cause); any other sync conflict, a
// remote that kept changing and an invalid policy are wrapped as
// "<SDK error>: <cause>" and match both the SDK error and the cause; every
// other error, and nil, pass through untouched.
//
// "Remote changed" and the conflicts that carry no document list (merge
// commits in the local history) cannot be produced deterministically through
// the client, so the mapping function, mapSyncErr, is called directly here.
// The sync vocabulary is the domain's (domain.SyncConflictError and the sync
// sentinels), which the git adapter returns and mapSyncErr translates: the
// wrapping, the texts and the *SyncConflictError fields must stay.
func TestSyncErrorsMapToExportedErrors(t *testing.T) {
	if err := mapSyncErr(nil); err != nil {
		t.Fatalf("nil must stay nil, got %v", err)
	}
	other := errors.New("fetch git repo: connection refused")
	if got := mapSyncErr(other); got != other {
		t.Fatalf("an unrelated error must pass through, got %v", got)
	}
	if got := mapSyncErr(context.Canceled); got != context.Canceled {
		t.Fatalf("a cancellation must pass through, got %v", got)
	}

	sentinels := []error{ErrSyncConflict, ErrRemoteChanged, ErrInvalidConflictPolicy}
	wrapped := []struct {
		name  string
		cause error
		match error
		inner error
		text  string
	}{
		{
			"push rejected", domain.ErrSyncConflict, ErrSyncConflict, domain.ErrSyncConflict,
			"ledgerdb-sdk: sync conflict: remote ahead; sync required",
		},
		{
			"merge commits",
			fmt.Errorf("%w: local history contains merge commits and cannot be replayed automatically", domain.ErrSyncConflict),
			ErrSyncConflict, domain.ErrSyncConflict,
			"ledgerdb-sdk: sync conflict: remote ahead; sync required: local history contains merge commits and cannot be replayed automatically",
		},
		{
			"remote changed",
			fmt.Errorf("%w (gave up after %d attempts): %v", domain.ErrRemoteChanged, 3, errors.New("push rejected")),
			ErrRemoteChanged, domain.ErrRemoteChanged,
			"ledgerdb-sdk: remote changed during sync: remote changed during sync; retry (gave up after 3 attempts): push rejected",
		},
		{
			"invalid policy",
			fmt.Errorf("%w: %q", domain.ErrInvalidConflictPolicy, "mine"),
			ErrInvalidConflictPolicy, domain.ErrInvalidConflictPolicy,
			`ledgerdb-sdk: invalid conflict policy: invalid conflict policy (use fail, theirs or ours): "mine"`,
		},
	}
	for _, tc := range wrapped {
		got := mapSyncErr(tc.cause)
		if got == nil || got.Error() != tc.text {
			t.Errorf("%s: error = %q, want %q", tc.name, got, tc.text)
			continue
		}
		for _, sentinel := range sentinels {
			if want := sentinel == tc.match; errors.Is(got, sentinel) != want {
				t.Errorf("%s: errors.Is(err, %q) = %v, want %v", tc.name, sentinel, !want, want)
			}
		}
		if !errors.Is(got, tc.inner) || !errors.Is(got, tc.cause) {
			t.Errorf("%s: the mapped error must still match its cause", tc.name)
		}
		var conflict *SyncConflictError
		if errors.As(got, &conflict) {
			t.Errorf("%s: must not be a *SyncConflictError", tc.name)
		}
	}

	cause := &domain.SyncConflictError{
		Conflicts: []domain.SyncConflict{
			{Collection: "users", DocID: "u1", Stream: "users/ab/cd/DOC_1"},
			{Stream: "notes/loose.txt"},
		},
		Ref:        "refs/ledgerdb/conflicts/20260102T030405.000000006Z",
		LocalHead:  "1111111111111111111111111111111111111111",
		RemoteHead: "2222222222222222222222222222222222222222",
		AmendMode:  true,
	}
	for _, in := range []error{cause, fmt.Errorf("sync: %w", cause)} {
		got := mapSyncErr(in)
		conflict, ok := got.(*SyncConflictError)
		if !ok {
			t.Fatalf("a conflict list must map to *SyncConflictError, got %T", got)
		}
		wantConflicts := []SyncConflict{
			{Collection: "users", DocID: "u1", Stream: "users/ab/cd/DOC_1"},
			{Stream: "notes/loose.txt"},
		}
		if !reflect.DeepEqual(conflict.Conflicts, wantConflicts) || conflict.Ref != cause.Ref ||
			conflict.LocalHead != cause.LocalHead || conflict.RemoteHead != cause.RemoteHead {
			t.Fatalf("mapped conflict = %+v, want the fields of %+v", conflict, cause)
		}
		if want := "ledgerdb-sdk: " + in.Error(); got.Error() != want {
			t.Fatalf("conflict message = %q, want %q", got.Error(), want)
		}
		if errors.Unwrap(got) != in {
			t.Fatalf("Unwrap() = %v, want the cause", errors.Unwrap(got))
		}
		if !errors.Is(got, ErrSyncConflict) || !errors.Is(got, domain.ErrSyncConflict) {
			t.Fatal("a conflict must match ErrSyncConflict and the domain's sync conflict")
		}
		if errors.Is(got, ErrRemoteChanged) || errors.Is(got, ErrInvalidConflictPolicy) {
			t.Fatal("a conflict must not match the other sync errors")
		}
		var inner *domain.SyncConflictError
		if !errors.As(got, &inner) || inner != cause {
			t.Fatal("the domain conflict must stay reachable with errors.As")
		}
	}

	// The exact message of a conflict: the document labels, the ref that
	// preserves the local commits, the advice, and the amend-mode note (the
	// SDK error has no field for it).
	wantText := "ledgerdb-sdk: sync conflict: 2 document(s) changed both locally and remotely (users/u1, notes/loose.txt)" +
		"; local commits preserved at refs/ledgerdb/conflicts/20260102T030405.000000006Z" +
		"; resolve with `ledgerdb sync --on-conflict theirs|ours`" +
		"; history mode amend makes commits without parent, so every update of a document the remote already has conflicts: use append mode for a repository that syncs"
	if got := mapSyncErr(cause).Error(); got != wantText {
		t.Fatalf("conflict message =\n %s\nwant\n %s", got, wantText)
	}

	// A conflict error without documents maps to a nil slice, not an empty one.
	empty := mapSyncErr(&domain.SyncConflictError{}).(*SyncConflictError)
	if empty.Conflicts != nil {
		t.Fatalf("no conflicts must map to a nil slice, got %#v", empty.Conflicts)
	}
	if got, want := empty.Error(), "ledgerdb-sdk: sync conflict: 0 document(s) changed both locally and remotely; resolve with `ledgerdb sync --on-conflict theirs|ours`"; got != want {
		t.Fatalf("empty conflict message = %q, want %q", got, want)
	}
}

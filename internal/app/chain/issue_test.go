package chain_test

// Tests of the issues that integrity verify and the snapshot run of
// maintenance report: the values of the Issue* codes, which are part of
// their JSON output, the Issue type and NewIssue, and IssueOf, the one table
// both classify a stream that fails to load or link with.

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// TestIssueCodeValues pins the value of every Issue* code: `integrity
// verify`, a failed restore and `maintenance snapshot` print them in their
// JSON output, so a changed value changes what callers parse. They are the
// values the codes had in integrity and in maintenance before both moved
// here.
func TestIssueCodeValues(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ got, want string }{
		{chain.IssueHeadRead, "head_read"},
		{chain.IssueHeadMissing, "head_missing"},
		{chain.IssueTxRead, "tx_read"},
		{chain.IssueTxMissing, "tx_missing"},
		{chain.IssueTxDecode, "tx_decode"},
		{chain.IssueTxInvalid, "tx_invalid"},
		{chain.IssueChain, "chain_invalid"},
		{chain.IssueStreamMismatch, "stream_mismatch"},
		{chain.IssueOrphanTx, "orphan_tx"},
		{chain.IssueRehydrate, "rehydrate_failed"},
		{chain.IssueStateMismatch, "state_mismatch"},
		{chain.IssueCanonicalize, "canonicalize_failed"},
		{chain.IssueWriteSnapshot, "write_failed"},
	} {
		if tc.got != tc.want {
			t.Errorf("issue code %q, want %q", tc.got, tc.want)
		}
	}
}

// TestNewIssue checks that NewIssue fills the three fields of an Issue from
// its three arguments, in their order, and pins the fields themselves: the
// CLI and the SDK convert an Issue to their output field by field, so the
// names, types and order stay (see Issue).
func TestNewIssue(t *testing.T) {
	t.Parallel()
	got := chain.NewIssue(streamTestPath, chain.IssueOrphanTx, "2 orphan tx(s)")
	if want := (chain.Issue{StreamPath: streamTestPath, Code: "orphan_tx", Message: "2 orphan tx(s)"}); got != want {
		t.Fatalf("NewIssue = %+v, want %+v", got, want)
	}
	typ := reflect.TypeOf(chain.Issue{})
	var fields []string
	for i := range typ.NumField() {
		fields = append(fields, typ.Field(i).Name+" "+typ.Field(i).Type.String())
	}
	if want := []string{"StreamPath string", "Code string", "Message string"}; !reflect.DeepEqual(fields, want) {
		t.Fatalf("Issue fields = %q, want %q", fields, want)
	}
}

// TestIssueOf checks the classification table row by row, bare and wrapped:
// the two errors that mean "no HEAD", chain.ErrStreamNotFound and
// domain.ErrDocNotFound, give head_missing with the message "HEAD not found"
// whatever their text; chain.ErrNoTxs, chain.ErrDecode and
// chain.ErrInvalidTx give tx_missing, tx_decode and tx_invalid with the
// error's own text; a structural error that no row names gives
// chain_invalid, and any other error tx_read, with its text too. A row wins
// over a structural error in the same chain of wrapped errors. The stream
// path is kept as it is.
func TestIssueOf(t *testing.T) {
	t.Parallel()
	decodeErr := fmt.Errorf("%w tx/1_put.txpb: %w", chain.ErrDecode, errors.New("unexpected EOF"))
	invalidErr := fmt.Errorf("%w tx/2_patch.txpb: %w", chain.ErrInvalidTx, domain.ErrTxIDRequired)
	for _, tc := range []struct {
		name        string
		err         error
		wantCode    string
		wantMessage string
	}{
		{"stream not found", chain.ErrStreamNotFound, chain.IssueHeadMissing, "HEAD not found"},
		{"stream not found, wrapped", fmt.Errorf("load: %w", chain.ErrStreamNotFound), chain.IssueHeadMissing, "HEAD not found"},
		{"document not found", domain.ErrDocNotFound, chain.IssueHeadMissing, "HEAD not found"},
		{"document not found, wrapped", fmt.Errorf("walk: %w", domain.ErrDocNotFound), chain.IssueHeadMissing, "HEAD not found"},
		{"no tx files", chain.ErrNoTxs, chain.IssueTxMissing, "no tx blobs found"},
		{"no tx files, wrapped", fmt.Errorf("stream x: %w", chain.ErrNoTxs), chain.IssueTxMissing, "stream x: no tx blobs found"},
		{"decode", chain.ErrDecode, chain.IssueTxDecode, "decode tx"},
		{"decode, wrapped", decodeErr, chain.IssueTxDecode, "decode tx tx/1_put.txpb: unexpected EOF"},
		{"invalid", chain.ErrInvalidTx, chain.IssueTxInvalid, "invalid tx"},
		{"invalid, wrapped", invalidErr, chain.IssueTxInvalid, "invalid tx tx/2_patch.txpb: tx id is required"},
		{"duplicate", fmt.Errorf("%w abc", chain.ErrDuplicateHash), chain.IssueChain, "duplicate tx hash abc"},
		{"cycle", fmt.Errorf("%w at abc", chain.ErrCycle), chain.IssueChain, "cycle detected at abc"},
		{"missing tx", fmt.Errorf("%w feed", chain.ErrMissingTx), chain.IssueChain, "missing tx feed"},
		{"missing tx, wrapped", fmt.Errorf("verify: %w", fmt.Errorf("%w feed", chain.ErrMissingTx)), chain.IssueChain, "verify: missing tx feed"},
		{"a row wins over a structural error", errors.Join(chain.ErrMissingTx, chain.ErrNoTxs), chain.IssueTxMissing, "missing tx\nno tx blobs found"},
		{"a read failure", errBoom, chain.IssueTxRead, "boom"},
		{"a read failure, wrapped", fmt.Errorf("read tree: %w", errBoom), chain.IssueTxRead, "read tree: boom"},
		{"a cancelled read", context.Canceled, chain.IssueTxRead, "context canceled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			want := chain.Issue{StreamPath: streamTestPath, Code: tc.wantCode, Message: tc.wantMessage}
			if got := chain.IssueOf(streamTestPath, tc.err); got != want {
				t.Fatalf("IssueOf(%q) = %+v, want %+v", tc.err, got, want)
			}
		})
	}
}

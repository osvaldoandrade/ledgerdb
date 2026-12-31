package cli

import (
	"bytes"
	"strings"
	"testing"

	inspectapp "github.com/osvaldoandrade/ledgerdb/internal/app/inspect"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/spf13/cobra"
)

// TestInspectJSONLeavesOutAPayloadOfNoBytes pins what the JSON of `inspect
// blob` does with the snapshot and the patch of a transaction: each is
// embedded as the JSON it holds, and left out when it has no bytes, whether
// the transaction holds no slice at all or an empty one (a decoder may hand
// back either for a delete). The output takes the bytes of the transaction
// as they are: the helper that turned an empty slice into nil first changed
// nothing, since "omitempty" leaves out both.
func TestInspectJSONLeavesOutAPayloadOfNoBytes(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name            string
		snapshot, patch []byte
		want            []string // what the output holds
		wantNot         []string // what it does not
	}{
		{"a delete: no slice", nil, nil, nil, []string{`"snapshot"`, `"patch"`}},
		{"a delete: empty slices", []byte{}, []byte{}, nil, []string{`"snapshot"`, `"patch"`}},
		{"a put", []byte(`{"a":1}`), nil, []string{"\"snapshot\": {\n    \"a\": 1\n  }"}, []string{`"patch"`}},
		{"a patch", []byte{}, []byte(`[]`), []string{`"patch": []`}, []string{`"snapshot"`}},
	} {
		var out bytes.Buffer
		cmd := &cobra.Command{}
		cmd.SetOut(&out)
		result := inspectapp.BlobResult{ObjectHash: "o1", TxHash: "h1", Tx: domain.Transaction{TxID: "t1", Collection: "users", DocID: "u1", Snapshot: tc.snapshot, Patch: tc.patch}}
		if err := writeInspectResult(cmd, result, &RootOptions{JSONOutput: true}); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		for _, want := range tc.want {
			if !strings.Contains(out.String(), want) {
				t.Errorf("%s: the output lacks %s:\n%s", tc.name, want, out.String())
			}
		}
		for _, not := range tc.wantNot {
			if strings.Contains(out.String(), not) {
				t.Errorf("%s: the output holds %s:\n%s", tc.name, not, out.String())
			}
		}
	}
}

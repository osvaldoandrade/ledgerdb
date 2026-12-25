package ledgerdbsdk

import (
	"context"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// bigNumbersDoc holds numbers that do not survive a round trip through an
// IEEE 754 double, in the canonical form Get must return: members sorted,
// every number exactly as written.
const bigNumbersDoc = `{"amount":0.1234567890123456789,"exp":1E+400,"id":9007199254740993,"neg":-0,"price":1.50,"wide":123456789012345678901234567890}`

// TestPutGetPreservesNumberPrecision reproduces end to end the bug fixed in
// #129 (number canonicalization): put/get (and the SQLite sidecar) must
// return the exact number text that was written, after a put, after a patch
// and after an index sync. A document that went through a float64 would
// come back with other numbers, and its hash with them.
func TestPutGetPreservesNumberPrecision(t *testing.T) {
	ctx := context.Background()
	repoPath := newFormatTestRepo(t, domain.StreamLayoutSharded, domain.HistoryModeAppend)
	client := newFormatTestClient(t, offlineTestConfig(repoPath))

	input := `{ "wide": 123456789012345678901234567890, "id": 9007199254740993, "price": 1.50,
		"amount": 0.1234567890123456789, "neg": -0, "exp": 1E+400 }`
	if _, err := client.Put(ctx, "ledger", "big", []byte(input)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	doc, err := client.Get(ctx, "ledger", "big")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(doc.Payload) != bigNumbersDoc {
		t.Fatalf("number text changed:\n got  %s\n want %s", doc.Payload, bigNumbersDoc)
	}

	if _, err := client.Patch(ctx, "ledger", "big", []byte(`[{"op":"add","path":"/next","value":9007199254740995}]`)); err != nil {
		t.Fatalf("Patch: %v", err)
	}
	patched, err := client.Get(ctx, "ledger", "big")
	if err != nil {
		t.Fatalf("Get after patch: %v", err)
	}
	for _, want := range []string{`"id":9007199254740993`, `"next":9007199254740995`, `"price":1.50`, `"wide":123456789012345678901234567890`} {
		if !strings.Contains(string(patched.Payload), want) {
			t.Fatalf("expected %s after patch, got %s", want, patched.Payload)
		}
	}

	if err := client.OpenIndex(ctx); err != nil {
		t.Fatalf("OpenIndex: %v", err)
	}
	if _, err := client.SyncIndex(ctx); err != nil {
		t.Fatalf("SyncIndex: %v", err)
	}
	indexed, err := client.GetIndexed(ctx, "ledger", "big")
	if err != nil {
		t.Fatalf("GetIndexed: %v", err)
	}
	if string(indexed.Payload) != string(patched.Payload) {
		t.Fatalf("sidecar payload differs:\n got  %s\n want %s", indexed.Payload, patched.Payload)
	}
}

package integrity

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math/rand"
	"reflect"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Tests of the check that every transaction of a stream is of the document
// the stream is filed under (chain.IssueStreamMismatch): the rule itself
// (holds), what a verify reports for a stream filed under another document
// or collection and for a chain that mixes two documents, where the issue
// sits among the others, and what the check costs a valid stream. The tests
// of verify_git_test.go run the same check against repositories the git
// adapter wrote, in both layouts.

// TestHoldsOnlyTheStreamOfTheDocument checks the rule on paths: the stream
// of a document is the directory DOC_<its hash> below documents/<its
// collection>/, at the depth of the flat layout, of the sharded one or any
// other; a directory of another name, of another document's hash, below
// another collection (also one whose name only starts alike) or outside
// documents/ is not. It also pins testStreamPath, the literal the tests of
// verify_service_test.go file their transactions under.
func TestHoldsOnlyTheStreamOfTheDocument(t *testing.T) {
	hash := domain.HDSHash("users", "doc")
	other := domain.HDSHash("users", "other")
	if want := domain.StreamPath(domain.StreamLayoutFlat, "users", "doc"); testStreamPath != want {
		t.Fatalf("testStreamPath = %q, want the stream of users/doc, %q", testStreamPath, want)
	}
	for _, tc := range []struct {
		name, path string
		want       bool
	}{
		{"flat layout", domain.StreamPath(domain.StreamLayoutFlat, "users", "doc"), true},
		{"sharded layout", domain.StreamPath(domain.StreamLayoutSharded, "users", "doc"), true},
		{"any depth below the collection", "documents/users/x/y/z/DOC_" + hash, true},
		{"another document's hash", "documents/users/DOC_" + other, false},
		{"another document's hash, sharded", domain.StreamPath(domain.StreamLayoutSharded, "users", "other"), false},
		{"another collection", "documents/orders/DOC_" + hash, false},
		{"a collection whose name starts alike", "documents/users2/DOC_" + hash, false},
		{"a collection whose name is a prefix", "documents/use/DOC_" + hash, false},
		{"the collection as a fan-out directory", "documents/orders/users/DOC_" + hash, false},
		{"the state entry", domain.StatePath(domain.StreamLayoutFlat, "users", "doc"), false},
		{"right under documents", "documents/DOC_" + hash, false},
		{"no directory at all", "DOC_" + hash, false},
		{"not a stream directory", "documents/users/" + hash, false},
		{"a longer name", "documents/users/DOC_" + hash + "0", false},
		{"upper-case hash", "documents/users/DOC_" + strings.ToUpper(hash), false},
		{"the empty path", "", false},
	} {
		if got := holds(tc.path, "users", "doc"); got != tc.want {
			t.Errorf("%s: holds(%q, users, doc) = %v, want %v", tc.name, tc.path, got, tc.want)
		}
	}
	// A collection with a space, which every release accepted, and a document
	// id with a slash: the hash is over the raw names.
	for _, layout := range []domain.StreamLayout{domain.StreamLayoutFlat, domain.StreamLayoutSharded} {
		if path := domain.StreamPath(layout, "my users", "a/b"); !holds(path, "my users", "a/b") {
			t.Errorf("%s: holds refuses %q, the stream of my users/(a/b)", layout, path)
		}
	}
}

// TestVerifyReportsAMisfiledStream checks that a stream whose transactions
// link but are another document's is invalid with one stream_mismatch that
// counts them and names the first with its document: a whole stream filed
// under another document's hash, and one filed under its own hash in
// another collection. A read by key would serve it as the history of the
// wrong document. Before the check, both verified without issue.
func TestVerifyReportsAMisfiledStream(t *testing.T) {
	bob := func(t *testing.T) *streamBuilder {
		return newStreamBuilder(t, "bob").put(`{"a":1}`).patch(`[{"op":"replace","path":"/a","value":2}]`)
	}
	for _, tc := range []struct {
		name string
		path string // where the stream of users/bob is filed
	}{
		{"under another document's hash", domain.StreamPath(domain.StreamLayoutFlat, "users", "alice")},
		{"under another document's hash, sharded", domain.StreamPath(domain.StreamLayoutSharded, "users", "alice")},
		{"in another collection", domain.StreamPath(domain.StreamLayoutFlat, "orders", "bob")},
		{"in another collection, under its own hash", "documents/orders/DOC_" + domain.HDSHash("users", "bob")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, deep := range []bool{false, true} {
				data := bob(t).data(nil)
				data.Path = tc.path
				store := &scanStore{commit: "c1", streams: []StreamData{data, newStreamBuilder(t, "carol").put(`{"c":1}`).data(nil)}}
				result, err := newScanVerifier(t.TempDir(), store).Verify(context.Background(), VerifyOptions{Deep: deep})
				if err != nil {
					t.Fatalf("deep=%v: Verify: %v", deep, err)
				}
				// The newest transaction comes first: the chain is read from its head.
				want := []chain.Issue{{
					StreamPath: tc.path,
					Code:       chain.IssueStreamMismatch,
					Message:    "2 of 2 tx(s) belong to another document: " + data.Txs[1].Path + " is of users/bob",
				}}
				if result.Streams != 2 || result.Valid != 1 || !reflect.DeepEqual(result.Issues, want) {
					t.Fatalf("deep=%v: result %+v, want one valid stream and %+v", deep, result, want)
				}
			}
		})
	}
}

// TestVerifyReportsAChainThatMixesDocuments checks that a chain whose
// transactions link by hash but name two documents is a stream_mismatch
// that counts only the transactions of the document the stream is not filed
// under, wherever they sit in the chain. Before the check, it verified
// without issue, and a read of the one document rebuilt it from the other's
// transactions.
func TestVerifyReportsAChainThatMixesDocuments(t *testing.T) {
	patch := `[{"op":"replace","path":"/a","value":2}]`
	// of adds a patch of another document on top of the chain of b.
	of := func(b *streamBuilder, docID string) *streamBuilder {
		own := b.docID
		b.docID = docID
		b.patch(patch)
		b.docID = own
		return b
	}
	for _, tc := range []struct {
		name    string
		build   func(t *testing.T) *streamBuilder
		foreign int    // transactions of another document
		first   int    // index, in the stream's files, of the first one the chain meets from its head
		doc     string // its document
	}{
		{"at the head", func(t *testing.T) *streamBuilder {
			return of(newStreamBuilder(t, "alice").put(`{"a":1}`), "bob")
		}, 1, 1, "bob"},
		{"in the middle", func(t *testing.T) *streamBuilder {
			return of(newStreamBuilder(t, "alice").put(`{"a":1}`), "bob").patch(patch)
		}, 1, 1, "bob"},
		{"two documents, interleaved", func(t *testing.T) *streamBuilder {
			b := of(newStreamBuilder(t, "alice").put(`{"a":1}`), "bob").patch(patch)
			return of(of(b, "carol").patch(patch), "bob")
		}, 3, 5, "bob"},
		{"the root", func(t *testing.T) *streamBuilder {
			b := newStreamBuilder(t, "alice")
			b.docID = "bob"
			b.put(`{"a":1}`)
			b.docID = "alice"
			return b.patch(patch)
		}, 1, 0, "bob"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := tc.build(t).data(nil)
			store := &scanStore{commit: "c1", streams: []StreamData{data}}
			result, err := newScanVerifier(t.TempDir(), store).Verify(context.Background(), VerifyOptions{})
			if err != nil {
				t.Fatalf("Verify: %v", err)
			}
			want := []chain.Issue{{
				StreamPath: data.Path,
				Code:       chain.IssueStreamMismatch,
				Message:    fmt.Sprintf("%d of %d tx(s) belong to another document: %s is of users/%s", tc.foreign, len(data.Txs), data.Txs[tc.first].Path, tc.doc),
			}}
			if result.Valid != 0 || !reflect.DeepEqual(result.Issues, want) {
				t.Fatalf("result %+v, want %+v", result, want)
			}
		})
	}
}

// TestVerifyOrdersTheMismatchAmongTheIssues checks where the stream_mismatch
// sits and what it stops: after the checks that end a stream's verification
// (here a chain that does not link, which is reported alone), and before
// the orphans, the replay and the state entry, which are still checked and
// add up. An orphan of another document counts in both: every transaction
// of the stream is checked, not only the chain.
func TestVerifyOrdersTheMismatchAmongTheIssues(t *testing.T) {
	// alice's put, a patch of bob's that no chain reaches, and a state entry
	// that disagrees with the stream.
	b := newStreamBuilder(t, "alice").put(`{"a":1}`)
	head := b.head
	b.docID = "bob"
	b.patch(`[{"op":"replace","path":"/a","value":2}]`)
	b.docID = "alice"
	data := b.data(stateSnapshot(`{"a":"other"}`))
	data.HeadHash = head // HEAD stays on the put: the patch is an orphan

	store := &scanStore{commit: "c1", streams: []StreamData{data}}
	result, err := newScanVerifier(t.TempDir(), store).Verify(context.Background(), VerifyOptions{Deep: true})
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	want := []chain.Issue{
		{StreamPath: data.Path, Code: chain.IssueStreamMismatch, Message: "1 of 2 tx(s) belong to another document: " + data.Txs[1].Path + " is of users/bob"},
		{StreamPath: data.Path, Code: chain.IssueOrphanTx, Message: "1 orphan tx(s)"},
		{StreamPath: data.Path, Code: chain.IssueStateMismatch, Message: "state snapshot differs from the document rebuilt from the stream"},
	}
	if !reflect.DeepEqual(result.Issues, want) {
		t.Fatalf("issues %+v, want %+v", result.Issues, want)
	}

	// A chain that does not link ends the verification of its stream: the
	// documents of its transactions are not looked at.
	broken := newStreamBuilder(t, "bob").put(`{"a":1}`).patch(`[{"op":"replace","path":"/a","value":2}]`).data(nil)
	broken.Path = domain.StreamPath(domain.StreamLayoutFlat, "users", "alice")
	broken.Txs = broken.Txs[1:]
	store = &scanStore{commit: "c1", streams: []StreamData{broken}}
	result, err = newScanVerifier(t.TempDir(), store).Verify(context.Background(), VerifyOptions{Deep: true})
	if err != nil || len(result.Issues) != 1 || result.Issues[0].Code != chain.IssueChain {
		t.Fatalf("a chain that does not link: %+v, %v; want chain_invalid alone", result, err)
	}
}

// TestIsDocHashAgreesWithTheDomain pins isDocHash to domain.HDSHash, the
// rule that names every stream: it accepts exactly the hash the domain
// gives a collection and a document id, for plain names, empty ones, names
// with separators or bytes that are no UTF-8, and inputs shorter than,
// as long as and longer than its buffer; and it refuses that hash for
// another document, in upper case, cut short, extended or with one digit
// changed, whichever of its 64 digits that is and whatever byte replaces
// it (the digits are compared eight at a time).
func TestIsDocHashAgreesWithTheDomain(t *testing.T) {
	rng := rand.New(rand.NewSource(15))
	random := func(n int) string {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(rng.Intn(256))
		}
		return string(b)
	}
	pairs := [][2]string{{"users", "doc"}, {"", ""}, {"a/b", "c"}, {"a", "b/c"}, {"my users", "ünïcode"}, {"c", "\xff\x00/"}}
	for _, total := range []int{1, 100, 254, 255, 256, 257, 400, 5000} {
		cut := rng.Intn(total + 1)
		pairs = append(pairs, [2]string{random(cut), random(total - cut)})
	}
	for _, pair := range pairs {
		collection, docID := pair[0], pair[1]
		hash := domain.HDSHash(collection, docID)
		if !isDocHash(hash, collection, docID) {
			t.Errorf("isDocHash refuses HDSHash(%q, %q) = %s", collection, docID, hash)
		}
		flipped := []byte(hash)
		flipped[rng.Intn(len(flipped))] ^= 1 // another hex digit, or no digit at all
		for name, wrong := range map[string]string{
			"another document": domain.HDSHash(collection, docID+"x"),
			"upper case":       strings.ToUpper(hash),
			"cut short":        hash[:len(hash)-1],
			"extended":         hash + "0",
			"one digit off":    string(flipped),
			"empty":            "",
		} {
			if wrong != hash && isDocHash(wrong, collection, docID) {
				t.Errorf("isDocHash accepts %s (%q) for (%q, %q)", name, wrong, collection, docID)
			}
		}
	}
	hash := domain.HDSHash("users", "doc")
	for at := range len(hash) {
		for _, other := range []byte{hash[at] ^ 1, hash[at] ^ 0x20, hash[at] ^ 0x80, 0, '/', 'g'} {
			wrong := []byte(hash)
			if wrong[at] = other; isDocHash(string(wrong), "users", "doc") {
				t.Errorf("isDocHash accepts %q, digit %d of %q changed", wrong, at, hash)
			}
		}
	}
}

// TestHexDigits pins hexDigits to the plain encoding: for every digit at
// every place, and for random words, the eight bytes it returns, most
// significant first, are the lower-case hex text of the four bytes of the
// word.
func TestHexDigits(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	words := []uint32{0, 0xffffffff, 0x01234567, 0x89abcdef, 0x9a9a9a9a, 0xa9a9a9a9}
	for place := 0; place < 32; place += 4 {
		for digit := uint32(0); digit < 16; digit++ {
			words = append(words, digit<<place, ^(digit << place))
		}
	}
	for range 1000 {
		words = append(words, rng.Uint32())
	}
	for _, v := range words {
		var got, raw [8]byte
		binary.BigEndian.PutUint64(got[:], hexDigits(v))
		binary.BigEndian.PutUint32(raw[:4], v)
		if want := hex.EncodeToString(raw[:4]); string(got[:]) != want {
			t.Fatalf("hexDigits(%#08x) = %q, want %q", v, got[:], want)
		}
	}
}

// TestStrangersCostsAValidStreamOneHash checks what the check costs: a
// stream of one document allocates nothing, whether it has one transaction
// or a thousand (its one hash is computed on the stack), and a chain that
// alternates between two documents allocates the same whether it has four
// transactions or a thousand: each document is hashed once, however its
// transactions interleave.
func TestStrangersCostsAValidStreamOneHash(t *testing.T) {
	path := domain.StreamPath(domain.StreamLayoutSharded, "users", "doc")
	chainOf := func(n int, docs ...string) []chain.Entry {
		entries := make([]chain.Entry, n)
		for i := range entries {
			entries[i].Tx = domain.Transaction{Collection: "users", DocID: docs[i%len(docs)]}
		}
		return entries
	}
	allocs := func(entries []chain.Entry, wantForeign int) float64 {
		return testing.AllocsPerRun(50, func() {
			if n, _ := strangers(path, entries); n != wantForeign {
				t.Fatalf("strangers = %d, want %d", n, wantForeign)
			}
		})
	}
	if one, many := allocs(chainOf(1, "doc"), 0), allocs(chainOf(1000, "doc"), 0); one != 0 || many != 0 {
		t.Errorf("a valid stream: %v allocation(s) for one transaction, %v for a thousand; want none", one, many)
	}
	if few, lots := allocs(chainOf(4, "doc", "other"), 2), allocs(chainOf(1000, "doc", "other"), 500); few != lots {
		t.Errorf("two documents, alternating: %v allocation(s) for four transactions, %v for a thousand; want the same", few, lots)
	}
}

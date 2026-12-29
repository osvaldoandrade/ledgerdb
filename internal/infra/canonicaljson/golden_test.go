package canonicaljson

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math/rand"
	"strings"
	"testing"
)

// The canonical bytes of a document are hashed into its transaction, so
// they must never change: not with a new version of go-json-experiment, not
// with a refactoring. These tests pin them. If one fails, the change alters
// stored hashes; it needs a storage-contract decision, not a new expected
// value.

// TestCanonicalBytesArePinned pins the output, or the rejection, of inputs
// that exercise each canonicalization rule: member order by UTF-16 code
// units, minimal escaping, numbers kept verbatim, duplicate names, invalid
// UTF-8 and surrogates, and malformed JSON.
func TestCanonicalBytesArePinned(t *testing.T) {
	const rejected = "<rejected>"
	cases := []struct{ input, want string }{
		{`{}`, `{}`},
		{`[]`, `[]`},
		{`""`, `""`},
		{` {"a" : 1 } `, `{"a":1}`},
		{`{"b":1,"a":2}`, `{"a":2,"b":1}`},
		{`{"a":{"c":3,"b":2},"0":[{"z":1,"y":[]}]}`, `{"0":[{"y":[],"z":1}],"a":{"b":2,"c":3}}`},
		{`{"aB":1,"Ab":2,"ab":3,"AB":4,"a":5,"":6}`, `{"":6,"AB":4,"Ab":2,"a":5,"aB":1,"ab":3}`},
		// UTF-16 order: the surrogate pair of U+1F600 (D83D) sorts before
		// U+FB33 and U+FFFF, unlike in UTF-8 byte order.
		{`{"\uffff":1,"\ud83d\ude00":2,"\u00e9":3,"e":4,"E":5,"\ufb33":6}`, "{\"E\":5,\"e\":4,\"\u00e9\":3,\"\U0001F600\":2,\"\ufb33\":6,\"\uffff\":1}"},
		{`["\u0000\u001f\u007f\u2028\u2029"]`, "[\"\\u0000\\u001f\x7f\u2028\u2029\"]"},
		{`["\/"]`, `["/"]`},
		{`{"x":"\b\f\n\r\t\"\\"}`, `{"x":"\b\f\n\r\t\"\\"}`},
		{`["\u000a\u000A\u0022\u005c\u005C"]`, `["\n\n\"\\\\"]`},
		{"[\"\\u00E9\", \"\\u00e9\", \"\u00e9\"]", "[\"\u00e9\",\"\u00e9\",\"\u00e9\"]"},
		{`[0, -0, -0.0, 1.50, 1E+2, 1e-2, 0.00001]`, `[0,-0,-0.0,1.50,1E+2,1e-2,0.00001]`},
		{`[9007199254740993, 123456789012345678901234567890]`, `[9007199254740993,123456789012345678901234567890]`},
		{`[1e400, -1e-400, 1e1000000]`, `[1e400,-1e-400,1e1000000]`},
		{`{"a":1,"a":2}`, rejected},
		{`{"a":1,"\u0061":2}`, rejected},
		{`["\ud800"]`, rejected},
		{`["\udc00"]`, rejected},
		{`["\ud83d\u0041"]`, rejected},
		{"[\"\xff\"]", rejected},
		{"[\"\xed\xa0\x80\"]", rejected},
		{"\ufeff{}", rejected},
		{`{} {}`, rejected},
		{`[01]`, rejected},
		{`[+1]`, rejected},
		{`[.5]`, rejected},
		{`[1.]`, rejected},
		{`[NaN]`, rejected},
		{`[1,]`, rejected},
		{`{"a":1,}`, rejected},
		{`{1:2}`, rejected},
	}
	for _, tc := range cases {
		out, err := (Canonicalizer{}).Canonicalize(context.Background(), []byte(tc.input))
		got := string(out)
		if err != nil {
			got = rejected
		}
		if got != tc.want {
			t.Errorf("Canonicalize(%q) = %q, want %q (err %v)", tc.input, got, tc.want, err)
		}
	}
}

// corpusDigest is the SHA-256 of the lines TestCanonicalBytesOfRandomCorpus
// writes for randomCorpus(20000): each document's index, then its canonical
// bytes or "rejected".
const corpusDigest = "6c294760c4b1b5161a0397b7d8604f133f987e84a5185a57f3318e531ab7caf1"

// TestCanonicalBytesOfRandomCorpus canonicalizes 20,000 generated documents
// (one in eight passed through a corruption, most of which make it
// malformed) and compares a digest of every output and rejection with the
// recorded one. The corpus reaches combinations of the rules that the table
// above cannot list one by one. The floor of 15,000 accepted documents
// guards the corpus itself: a generator that drifted into mostly malformed
// input would leave the digest little to pin.
func TestCanonicalBytesOfRandomCorpus(t *testing.T) {
	sum := sha256.New()
	accepted := 0
	for i, doc := range randomCorpus(20000) {
		out, err := (Canonicalizer{}).Canonicalize(context.Background(), doc)
		if err != nil {
			_, _ = fmt.Fprintf(sum, "%d rejected\n", i)
			continue
		}
		accepted++
		_, _ = fmt.Fprintf(sum, "%d %d:%s\n", i, len(out), out)
	}
	if accepted < 15000 {
		t.Fatalf("only %d of 20000 documents were accepted: the generator changed", accepted)
	}
	if got := hex.EncodeToString(sum.Sum(nil)); got != corpusDigest {
		t.Fatalf("canonical bytes of the random corpus changed: digest %s, want %s", got, corpusDigest)
	}
}

// randomCorpus returns n JSON documents generated from a fixed seed
// (math/rand keeps the sequence of a seeded source stable across Go
// releases): nested objects and arrays, keys and strings mixing ASCII,
// control characters, non-ASCII and astral characters with randomly chosen
// valid escapes, numbers of every shape, random whitespace, and malformed
// variants of some documents. The corpus of n documents is the beginning of
// any larger one.
//
// Guarantees: each call builds its own source and tables and shares nothing
// with another, so a given n always gives the same documents, byte for
// byte; corpusDigest depends on that (see corpusGen).
//
// Time: O(n·s) | Space: O(n·s), where s is the mean size of a document.
func randomCorpus(n int) [][]byte {
	g := &corpusGen{
		r: rand.New(rand.NewSource(20261224)),
		alphabet: []rune{
			'a', 'b', 'z', 'A', 'Z', '0', '9', ' ', '_', '-', '.', '/', '\\', '"', '\'', '<', '>', '&', '=',
			0x00, 0x01, 0x08, 0x09, 0x0a, 0x0c, 0x0d, 0x1f, 0x7f, 0x80, 0x9f, 0xa0, 0xad,
			'\u00e9', '\u00fc', '\u00df', '\u03a9', '\u0436', '\u4e2d', '\u6587', '\u2028', '\u2029', '\ufeff', '\ufffd', '\uffff', '\ufb33', '\u0301',
			'\U0001F600', '\U0001D11E', '\U0010ffff', '\U00010000',
		},
		numbers: []string{
			"0", "-0", "0.0", "-0.0", "1", "-1", "1.0", "1.50", "100", "1e10", "1E+10", "1e-7", "1E-07",
			"9007199254740993", "-9007199254740993", "18446744073709551616", "123456789012345678901234567890",
			"0.1", "0.30000000000000004", "1e400", "-1e400", "1e-400", "5e-324", "1.7976931348623157e308",
			"2.2250738585072014e-308", "1.0e0", "0e0", "0E-0", "-0e+00", "3.14159265358979323846264338327950288",
		},
	}
	// The edits applied to one document in eight, most of which make it
	// malformed: a trailing comma after the value or inside a container, a
	// doubled colon, invalid UTF-8, a lone surrogate, a raw control
	// character, a leading zero, a byte order mark, text after the value,
	// and a plus after the first "e".
	corruptions := []func(string) string{
		func(s string) string { return s + "," },
		func(s string) string { return strings.Replace(s, ":", "::", 1) },
		func(s string) string { return strings.Replace(s, `"`, "\"\xff", 1) },
		func(s string) string { return strings.Replace(s, `"`, `"\ud800`, 1) },
		func(s string) string { return strings.Replace(s, `"`, `"\udc00x`, 1) },
		func(s string) string { return strings.Replace(s, "1", "01", 1) },
		func(s string) string { return "\ufeff" + s },
		func(s string) string { return s + " x" },
		func(s string) string { return strings.Replace(s, "]", ",]", 1) },
		func(s string) string { return strings.Replace(s, "}", ",}", 1) },
		func(s string) string { return strings.Replace(s, `"`, "\"\x01", 1) },
		func(s string) string { return strings.Replace(s, "e", "e+", 1) },
	}
	docs := make([][]byte, n)
	for i := range docs {
		var b strings.Builder
		g.value(&b, 0)
		doc := b.String()
		if g.r.Intn(8) == 0 {
			doc = corruptions[g.r.Intn(len(corruptions))](doc)
		}
		docs[i] = []byte(doc)
	}
	return docs
}

// corpusGen is the generator behind randomCorpus: a seeded source and the
// tables its methods draw from. randomCorpus builds one per corpus; nothing
// writes the tables afterwards.
//
// Invariants: the methods draw from r in a fixed number and order. One draw
// more or less, or two swapped, changes every document after it, and so
// corpusDigest, even when the canonicalizer is untouched.
// Concurrency: one goroutine at a time, as rand.Rand requires.
type corpusGen struct {
	r *rand.Rand
	// alphabet holds the characters str draws from: ASCII (JSON's own
	// punctuation and the HTML characters among them), the control
	// characters JSON must escape, characters that are not ASCII (a
	// combining accent, the line and paragraph separators, a byte order
	// mark, non-characters) and astral characters, which an escape writes as
	// a surrogate pair.
	alphabet []rune
	// numbers holds the number spellings number picks one time in four:
	// signed zeros, exponents in both cases, integers beyond 2^53 and 64
	// bits, values beyond the range of a double and long decimals.
	numbers []string
}

// value writes a random JSON value at nesting depth, with random white space
// around it: an object or an array of up to six members (from depth 6 on,
// only scalars), a string, a number or a literal.
//
// Time: O(s) | Space: O(s), where s is the size of the value written to b;
// the recursion is at most seven calls deep.
func (g *corpusGen) value(b *strings.Builder, depth int) {
	g.space(b)
	kind := g.r.Intn(10)
	if depth >= 6 && kind < 4 {
		kind = 4 + g.r.Intn(6)
	}
	switch {
	case kind < 2:
		b.WriteByte('{')
		for i, n := 0, g.r.Intn(7); i < n; i++ {
			if i > 0 {
				b.WriteByte(',')
			}
			g.space(b)
			g.str(b, g.r.Intn(5))
			g.space(b)
			b.WriteByte(':')
			g.value(b, depth+1)
		}
		g.space(b)
		b.WriteByte('}')
	case kind < 4:
		b.WriteByte('[')
		for i, n := 0, g.r.Intn(7); i < n; i++ {
			if i > 0 {
				b.WriteByte(',')
			}
			g.value(b, depth+1)
		}
		g.space(b)
		b.WriteByte(']')
	case kind < 6:
		g.str(b, g.r.Intn(40))
	case kind < 8:
		g.number(b)
	default:
		b.WriteString([]string{"true", "false", "null"}[g.r.Intn(3)])
	}
	g.space(b)
}

// space writes, one time in three, one to three random white space
// characters.
//
// Time: O(1) | Space: O(1).
func (g *corpusGen) space(b *strings.Builder) {
	if g.r.Intn(3) != 0 {
		return
	}
	for n := 1 + g.r.Intn(3); n > 0; n-- {
		b.WriteByte(" \t\n\r"[g.r.Intn(4)])
	}
}

// str writes a JSON string of n random characters of alphabet, each escaped
// or not at random (always escaped where JSON requires it).
//
// Time: O(n) | Space: O(n).
func (g *corpusGen) str(b *strings.Builder, n int) {
	short := map[rune]string{'"': `\"`, '\\': `\\`, '/': `\/`, '\n': `\n`, '\t': `\t`, '\r': `\r`, '\b': `\b`, '\f': `\f`}
	b.WriteByte('"')
	for ; n > 0; n-- {
		c := g.alphabet[g.r.Intn(len(g.alphabet))]
		choice := g.r.Intn(10)
		esc, hasShort := short[c]
		switch {
		case hasShort && (choice < 7 || (c == '/' && choice < 3)):
			if c == '/' && choice >= 3 {
				b.WriteRune(c)
			} else {
				b.WriteString(esc)
			}
		case c < 0x20 || c == '"' || c == '\\' || choice < 3:
			format := `\u%04x`
			if g.r.Intn(2) == 0 {
				format = `\u%04X`
			}
			if c > 0xffff {
				c -= 0x10000
				fmt.Fprintf(b, format, 0xd800+(c>>10)&0x3ff)
				fmt.Fprintf(b, format, 0xdc00+c&0x3ff)
			} else {
				fmt.Fprintf(b, format, c)
			}
		default:
			b.WriteRune(c)
		}
	}
	b.WriteByte('"')
}

// number writes a random number: one time in four a spelling of numbers,
// otherwise a valid number built at random (an optional minus, an integer
// part of up to 25 digits, an optional fraction and exponent).
//
// Time: O(1) | Space: O(1): at most 53 characters.
func (g *corpusGen) number(b *strings.Builder) {
	if g.r.Intn(4) == 0 {
		b.WriteString(g.numbers[g.r.Intn(len(g.numbers))])
		return
	}
	if g.r.Intn(3) == 0 {
		b.WriteByte('-')
	}
	if g.r.Intn(5) == 0 {
		b.WriteByte('0')
	} else {
		b.WriteByte(byte('1' + g.r.Intn(9)))
		for n := g.r.Intn(25); n > 0; n-- {
			b.WriteByte(byte('0' + g.r.Intn(10)))
		}
	}
	if g.r.Intn(2) == 0 {
		b.WriteByte('.')
		for n := 1 + g.r.Intn(20); n > 0; n-- {
			b.WriteByte(byte('0' + g.r.Intn(10)))
		}
	}
	if g.r.Intn(3) == 0 {
		b.WriteByte("eE"[g.r.Intn(2)])
		if sign := g.r.Intn(3); sign > 0 {
			b.WriteByte("+-"[sign-1])
		}
		for n := 1 + g.r.Intn(4); n > 0; n-- {
			b.WriteByte(byte('0' + g.r.Intn(10)))
		}
	}
}

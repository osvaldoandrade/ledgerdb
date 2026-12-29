package canonicaljson

import (
	"context"
	"errors"
	"testing"
)

// canonicalize returns the canonical form of input and fails the test on an
// error.
func canonicalize(t *testing.T, input string) string {
	t.Helper()
	out, err := (Canonicalizer{}).Canonicalize(context.Background(), []byte(input))
	if err != nil {
		t.Fatalf("Canonicalize(%s) returned error: %v", input, err)
	}
	return string(out)
}

// TestCanonicalizeSortsKeys checks that members come out sorted by name.
func TestCanonicalizeSortsKeys(t *testing.T) {
	input := []byte(`{"b":1,"a":2}`)
	out, err := (Canonicalizer{}).Canonicalize(context.Background(), input)
	if err != nil {
		t.Fatalf("Canonicalize returned error: %v", err)
	}

	expected := `{"a":2,"b":1}`
	if string(out) != expected {
		t.Fatalf("expected %s, got %s", expected, string(out))
	}
}

// TestCanonicalizePreservesNumbersVerbatim checks that numbers keep the exact
// text the client sent, the one deliberate deviation from RFC 8785. It
// reproduces the bug fixed in #129: RFC 8785 number canonicalization treats
// every number as an IEEE 754 double, silently corrupting integers beyond
// 2^53 and long decimals, so a ledger would store another value than the one
// it was given.
func TestCanonicalizePreservesNumbersVerbatim(t *testing.T) {
	cases := []struct {
		name  string
		input string
		want  string
	}{
		{"above 2^53", `{"n":9007199254740993}`, `{"n":9007199254740993}`},
		{"18 digit int", `{"n":123456789012345678}`, `{"n":123456789012345678}`},
		{"negative 19 digit int", `{"n":-1234567890123456789}`, `{"n":-1234567890123456789}`},
		{"uint64 max", `{"n":18446744073709551615}`, `{"n":18446744073709551615}`},
		{"beyond 64 bits", `{"n":123456789012345678901234567890}`, `{"n":123456789012345678901234567890}`},
		{"long decimal", `{"n":0.1234567890123456789}`, `{"n":0.1234567890123456789}`},
		{"trailing zero", `{"n":1.50}`, `{"n":1.50}`},
		{"negative zero", `{"n":-0}`, `{"n":-0}`},
		{"negative zero float", `{"n":-0.0}`, `{"n":-0.0}`},
		{"exponent", `{"n":1e2}`, `{"n":1e2}`},
		{"upper exponent with sign", `{"n":2.5E+10}`, `{"n":2.5E+10}`},
		{"negative exponent", `{"n":1e-7}`, `{"n":1e-7}`},
		{"huge exponent", `{"n":1e400}`, `{"n":1e400}`},
		{"top-level number", `9007199254740993`, `9007199254740993`},
		{
			"nested",
			`{"z":[9007199254740993,{"b":0.10,"a":-0}],"a":{"id":12345678901234567890}}`,
			`{"a":{"id":12345678901234567890},"z":[9007199254740993,{"a":-0,"b":0.10}]}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := canonicalize(t, tc.input); got != tc.want {
				t.Fatalf("expected %s, got %s", tc.want, got)
			}
		})
	}
}

// TestCanonicalizeStillNormalizesStructure checks that everything except
// number formatting is still canonicalized (white space, member order by
// UTF-16 code units, string escapes), so equal documents keep producing
// equal bytes (and equal tx hashes).
func TestCanonicalizeStillNormalizesStructure(t *testing.T) {
	cases := []struct {
		name  string
		input string
		want  string
	}{
		{"whitespace", " {\n\t\"b\" : [ 1 , 2 ] ,\r\n \"a\" : true } ", `{"a":true,"b":[1,2]}`},
		{"nested key order", `{"b":{"y":1,"x":2},"a":[{"d":1,"c":2}]}`, `{"a":[{"c":2,"d":1}],"b":{"x":2,"y":1}}`},
		// RFC 8785 orders keys by UTF-16 code units: U+1F600 (a surrogate
		// pair starting at 0xD83D) sorts before U+FF61, unlike in UTF-8.
		{"key order by UTF-16 code units", `{"\uff61":1,"\ud83d\ude00":2,"a":3}`, `{"a":3,"😀":2,"｡":1}`},
		{"string escapes minimized", `{"s":"\u0041\/\u00e9"}`, `{"s":"A/é"}`},
		{"literals", `[ null , false , true ]`, `[null,false,true]`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := canonicalize(t, tc.input); got != tc.want {
				t.Fatalf("expected %s, got %s", tc.want, got)
			}
		})
	}
}

// TestCanonicalizeIsIdempotent checks that the canonical form of a canonical
// form is itself, so a stored document hashes the same when it is
// canonicalized again.
func TestCanonicalizeIsIdempotent(t *testing.T) {
	inputs := []string{
		`{"z":[9007199254740993,{"b":0.10,"a":-0}],"a":{"id":12345678901234567890, "e": 1E-7}}`,
		` [ 1.50 , "x" , {"k" : null} ] `,
		`{"b":1,"a":2}`,
	}
	for _, input := range inputs {
		once := canonicalize(t, input)
		twice := canonicalize(t, once)
		if once != twice {
			t.Fatalf("not idempotent: %s -> %s -> %s", input, once, twice)
		}
	}
}

// TestCanonicalizeRejectsInvalidJSON checks that malformed JSON, numbers JSON
// does not allow and a member name given twice are refused.
func TestCanonicalizeRejectsInvalidJSON(t *testing.T) {
	for _, input := range []string{`{"a":}`, `{"a":01}`, `{"a":1.}`, `{"a":+1}`, `{"a":NaN}`, `{"a":1,"a":2}`} {
		if _, err := (Canonicalizer{}).Canonicalize(context.Background(), []byte(input)); err == nil {
			t.Fatalf("expected an error for %s", input)
		}
	}
}

// TestCanonicalizeDoesNotModifyInput checks that the caller's bytes stay as
// they were: jsontext rewrites a value in place, so the canonicalizer must
// work on a copy.
func TestCanonicalizeDoesNotModifyInput(t *testing.T) {
	input := []byte(` {"b":1, "a":2} `)
	snapshot := string(input)
	if _, err := (Canonicalizer{}).Canonicalize(context.Background(), input); err != nil {
		t.Fatalf("Canonicalize returned error: %v", err)
	}
	if string(input) != snapshot {
		t.Fatalf("input was modified: %q", input)
	}
}

// TestCanonicalizeHonorsContext checks that a canceled context fails the call
// with context.Canceled.
func TestCanonicalizeHonorsContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := (Canonicalizer{}).Canonicalize(ctx, []byte(`{}`)); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

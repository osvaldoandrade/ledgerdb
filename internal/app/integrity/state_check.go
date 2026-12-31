package integrity

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// compareState returns "" when the state/ entry agrees with the head state
// rebuilt from the stream, or a description of the difference, which a deep
// verify reports as a chain.IssueStateMismatch.
//
// The comparison is semantic: state snapshots are canonicalized while a
// rebuilt document is the raw output of JSON patches, so key order,
// whitespace and number spelling (1.50 vs 1.5) are ignored. Restores run a
// deep verify, so a false positive here would make valid backups unusable.
//
// Requires: head is the state at the head of the stream's chain.
// Guarantees: the first difference found is described, the checks running
// in this order: the state decodes, belongs to the stream's document,
// agrees on deletion, carries a snapshot, and its snapshot is the rebuilt
// document.
// Errors: none; a state that cannot be decoded or compared is described.
// Concurrency: no shared state; the workers call it at once.
//
// Time: O(t + d) | Space: O(t + d), where t is the size of the state
// transaction and d the size of the documents compared.
func compareState(decoder chain.Decoder, stateBlob chain.TxBlob, head chain.State) string {
	stateTx, err := decoder.Decode(stateBlob.Bytes)
	if err != nil {
		return fmt.Sprintf("decode state %s: %v", stateBlob.Path, err)
	}
	headTx := head.Head.Tx
	if stateTx.Collection != headTx.Collection || stateTx.DocID != headTx.DocID {
		return fmt.Sprintf("state belongs to %s/%s, the stream to %s/%s",
			stateTx.Collection, stateTx.DocID, headTx.Collection, headTx.DocID)
	}

	switch {
	case head.Deleted && stateTx.Op == domain.TxOpDelete:
		return ""
	case head.Deleted:
		return fmt.Sprintf("document is deleted but state holds a %s", stateTx.Op)
	case stateTx.Op == domain.TxOpDelete:
		return "state is deleted but the document is not"
	case !chain.IsSnapshot(stateTx):
		return fmt.Sprintf("state %s carries no snapshot", stateTx.Op)
	case head.Doc == nil:
		return "document rebuilt from the stream is empty"
	}

	equal, err := jsonEqual(stateTx.Snapshot, head.Doc)
	if err != nil {
		return fmt.Sprintf("compare state: %v", err)
	}
	if !equal {
		return "state snapshot differs from the document rebuilt from the stream"
	}
	return ""
}

// jsonEqual reports whether a and b encode the same JSON value: object key
// order and whitespace are ignored and numbers compare by exact decimal
// value. Identical bytes are equal without being parsed.
//
// Errors: decodeJSON's, for an input that is not exactly one JSON value.
//
// Time: O(n) | Space: O(n), where n is len(a) + len(b).
func jsonEqual(a, b []byte) (bool, error) {
	if bytes.Equal(a, b) {
		return true, nil
	}
	va, err := decodeJSON(a)
	if err != nil {
		return false, err
	}
	vb, err := decodeJSON(b)
	if err != nil {
		return false, err
	}
	return jsonValuesEqual(va, vb), nil
}

// decodeJSON parses data as exactly one JSON value, with every number kept
// as its text (json.Number): float64 would merge distinct big numbers.
//
// Errors: the decoder's error, as it is; an error of its own when anything
// but white space follows the value.
//
// Time: O(n) | Space: O(n), where n is len(data).
func decodeJSON(data []byte) (any, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("trailing data after JSON value")
	}
	return value, nil
}

// jsonValuesEqual reports whether two values decoded by decodeJSON are
// equal: numbers by decimal value, arrays element by element, objects key by
// key in any order, and nil, booleans and strings by ==, which is false for
// values of two different types.
//
// Time: O(n) | Space: O(h + m), where n is the size of a and b (their
// values, with the text of every string and number), h the depth of their
// nesting (the recursion) and m the length of their longest number
// (jsonNumbersEqual).
func jsonValuesEqual(a, b any) bool {
	switch x := a.(type) {
	case json.Number:
		y, ok := b.(json.Number)
		return ok && jsonNumbersEqual(string(x), string(y))
	case []any:
		y, ok := b.([]any)
		return ok && slices.EqualFunc(x, y, jsonValuesEqual)
	case map[string]any:
		y, ok := b.(map[string]any)
		return ok && maps.EqualFunc(x, y, jsonValuesEqual)
	}
	return a == b
}

// jsonNumbersEqual reports whether the JSON numbers a and b have the same
// decimal value: 1.50, 1.5 and 15e-1 are equal, 9007199254740993 and
// 9007199254740992 are not. A number parseDecimal refuses equals only its
// own spelling.
//
// Time: O(n) | Space: O(n), where n is len(a) + len(b).
func jsonNumbersEqual(a, b string) bool {
	if a == b {
		return true
	}
	da, okA := parseDecimal(a)
	db, okB := parseDecimal(b)
	return okA && okB && da == db
}

// decimal is a JSON number normalized to sign × digits × 10^exp, with no
// leading or trailing zeros in digits; zero is the zero value (so -0 == 0).
// Normalizing the text keeps the comparison exact and cheap even for huge
// exponents, which big-number arithmetic would have to expand.
type decimal struct {
	negative bool
	digits   string
	exp      int64
}

// parseDecimal normalizes the JSON number s into a decimal, so that two
// numbers have the same value exactly when their decimals are equal.
//
// Errors: ok is false for text that is not a JSON number (leading zeros
// aside, which it accepts) and for an exponent outside the range of an
// int32.
//
// Time: O(n) | Space: O(n), where n is len(s).
func parseDecimal(s string) (decimal, bool) {
	rest, negative := strings.CutPrefix(s, "-")
	intPart, rest := cutDigits(rest)
	if intPart == "" {
		return decimal{}, false
	}
	frac := ""
	if after, ok := strings.CutPrefix(rest, "."); ok {
		if frac, rest = cutDigits(after); frac == "" {
			return decimal{}, false
		}
	}
	var exp int64
	if rest != "" && (rest[0] == 'e' || rest[0] == 'E') {
		parsed, err := strconv.ParseInt(rest[1:], 10, 32) // an optional sign, then digits
		if err != nil {
			return decimal{}, false
		}
		exp, rest = parsed, ""
	}
	if rest != "" {
		return decimal{}, false
	}

	digits := strings.TrimLeft(intPart+frac, "0")
	exp -= int64(len(frac))
	trimmed := strings.TrimRight(digits, "0")
	exp += int64(len(digits) - len(trimmed))
	if trimmed == "" {
		return decimal{}, true
	}
	return decimal{negative: negative, digits: trimmed, exp: exp}, true
}

// cutDigits splits s after its leading run of ASCII digits.
//
// Time: O(n) | Space: O(1), where n is the length of the run.
func cutDigits(s string) (digits, rest string) {
	i := 0
	for i < len(s) && '0' <= s[i] && s[i] <= '9' {
		i++
	}
	return s[:i], s[i:]
}

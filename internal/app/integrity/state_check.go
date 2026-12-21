package integrity

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// IssueStateMismatch reports a state/ entry that does not hold the document
// rebuilt from its stream (deep verify only).
const IssueStateMismatch = "state_mismatch"

// compareState returns "" when the state/ entry agrees with the head state
// rebuilt from the stream, or a description of the difference.
//
// The comparison is semantic: state snapshots are canonicalized while a
// rebuilt document is the raw output of JSON patches, so key order,
// whitespace and number spelling (1.50 vs 1.5) are ignored. Restores run a
// deep verify, so a false positive here would make valid backups unusable.
func compareState(decoder Decoder, stateBlob doc.TxBlob, head chain.State) string {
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
// order and whitespace are ignored and numbers compare by exact decimal value.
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

func decodeJSON(data []byte) (any, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber() // keep the exact digits; float64 would merge distinct big numbers
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("trailing data after JSON value")
	}
	return value, nil
}

func jsonValuesEqual(a, b any) bool {
	switch x := a.(type) {
	case nil:
		return b == nil
	case bool:
		y, ok := b.(bool)
		return ok && x == y
	case string:
		y, ok := b.(string)
		return ok && x == y
	case json.Number:
		y, ok := b.(json.Number)
		return ok && jsonNumbersEqual(string(x), string(y))
	case []any:
		y, ok := b.([]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for i := range x {
			if !jsonValuesEqual(x[i], y[i]) {
				return false
			}
		}
		return true
	case map[string]any:
		y, ok := b.(map[string]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for key, xv := range x {
			yv, ok := y[key]
			if !ok || !jsonValuesEqual(xv, yv) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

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

func parseDecimal(s string) (decimal, bool) {
	i := 0
	negative := false
	if i < len(s) && s[i] == '-' {
		negative = true
		i++
	}
	intStart := i
	for i < len(s) && isDigit(s[i]) {
		i++
	}
	intPart := s[intStart:i]
	if intPart == "" {
		return decimal{}, false
	}
	frac := ""
	if i < len(s) && s[i] == '.' {
		i++
		fracStart := i
		for i < len(s) && isDigit(s[i]) {
			i++
		}
		frac = s[fracStart:i]
		if frac == "" {
			return decimal{}, false
		}
	}
	var exp int64
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		expStart := i
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			i++
		}
		for i < len(s) && isDigit(s[i]) {
			i++
		}
		parsed, err := strconv.ParseInt(s[expStart:i], 10, 32)
		if err != nil {
			return decimal{}, false
		}
		exp = parsed
	}
	if i != len(s) {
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

func isDigit(c byte) bool {
	return c >= '0' && c <= '9'
}

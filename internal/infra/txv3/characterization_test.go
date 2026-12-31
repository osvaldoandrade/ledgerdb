package txv3

import (
	"bytes"
	"encoding/hex"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"google.golang.org/protobuf/proto"
)

// plainSpaces replaces the non-breaking spaces of s by plain ones. protobuf-go
// writes its "proto:" prefix with one or the other, chosen per binary, to
// keep callers from comparing its error texts. Everything else in the text is
// fixed, so the tests compare the text after this.
func plainSpaces(s string) string {
	return strings.ReplaceAll(s, "\u00a0", " ")
}

// fromHex decodes the hex form of a TxV3 message, written by hand in a
// test; it fails the test with t.Fatalf when the text is not hex.
func fromHex(t *testing.T, s string) []byte {
	t.Helper()
	data, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("bad hex in the test: %v", err)
	}
	return data
}

// minimalPut returns the smallest transaction Encode accepts, whose TxV3
// bytes are minimalPutHex: tx_id "t", timestamp 1, collection "c", doc_id
// "d", op PUT, snapshot "s". Every call returns a new value with its own
// snapshot, so a test may change it freely.
func minimalPut() domain.Transaction {
	return domain.Transaction{TxID: "t", Timestamp: 1, Collection: "c", DocID: "d", Op: domain.TxOpPut, Snapshot: []byte("s")}
}

// minimalPutHex is the TxV3 encoding of minimalPut, in hex.
const minimalPutHex = "0a017410011a01632201642801320173"

// domainSentinels returns the validation errors of domain.Transaction, a new
// slice on every call. The CLI reports an error that matches one of them as
// a mistake of the caller, so the tests check that the codec's own errors
// match none.
func domainSentinels() []error {
	return []error{
		domain.ErrTxIDRequired,
		domain.ErrTimestampRequired,
		domain.ErrCollectionRequired,
		domain.ErrDocIDRequired,
		domain.ErrInvalidOp,
		domain.ErrMissingPayload,
		domain.ErrUnexpectedPayload,
		domain.ErrMultiplePayloads,
	}
}

// shape is a transaction and the hex of the TxV3 bytes Encode gives it
// today, under the name of its sub-test.
type shape struct {
	name string
	tx   domain.Transaction
	hex  string
}

// shapes returns, as a new slice on every call, the transactions
// golden_test.go does not hold, with the bytes Encode gives them today:
// every operation with every field it can carry at once (the golden put has
// no parent hash, the golden delete no schema version, and the golden merge
// neither, nor a patch), the ends of the timestamp range, strings that are
// not ASCII, a payload that is not text, and the smallest messages.
func shapes() []shape {
	return []shape{
		{
			name: "put with every field",
			tx:   domain.Transaction{TxID: "01JBX7Q8ZJ5V6Q0E9Y3W2K4M1X", Timestamp: 1767225600623456789, Collection: "users", DocID: "user_6", Op: domain.TxOpPut, Snapshot: []byte(`{"n":6}`), ParentHash: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", SchemaVersion: "v2"},
			hex:  "0a1a30314a42583751385a4a35563651304539593357324b344d31581095e48c99a1ca9cc3181a0575736572732206757365725f3628014240303132333435363738396162636465663031323334353637383961626364656630313233343536373839616263646566303132333435363738396162636465664a02763232077b226e223a367d",
		},
		{
			name: "patch with every field",
			tx:   domain.Transaction{TxID: "01JBX7Q8ZJ5V6Q0E9Y3W2K4M1Y", Timestamp: 1767225600723456789, Collection: "users", DocID: "user_6", Op: domain.TxOpPatch, Patch: []byte(`[{"op":"remove","path":"/n"}]`), ParentHash: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", SchemaVersion: "v2"},
			hex:  "0a1a30314a42583751385a4a35563651304539593357324b344d31591095a6e4c8a1ca9cc3181a0575736572732206757365725f3628024240303132333435363738396162636465663031323334353637383961626364656630313233343536373839616263646566303132333435363738396162636465664a0276323a1d5b7b226f70223a2272656d6f7665222c2270617468223a222f6e227d5d",
		},
		{
			name: "delete with every field",
			tx:   domain.Transaction{TxID: "01JBX7Q8ZJ5V6Q0E9Y3W2K4M1Z", Timestamp: 1767225600823456789, Collection: "users", DocID: "user_6", Op: domain.TxOpDelete, ParentHash: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", SchemaVersion: "v2"},
			hex:  "0a1a30314a42583751385a4a35563651304539593357324b344d315a1095e8bbf8a1ca9cc3181a0575736572732206757365725f3628034240303132333435363738396162636465663031323334353637383961626364656630313233343536373839616263646566303132333435363738396162636465664a027632",
		},
		{
			name: "merge with a snapshot and every field",
			tx:   domain.Transaction{TxID: "01JBX7Q8ZJ5V6Q0E9Y3W2K4M20", Timestamp: 1767225600923456789, Collection: "users", DocID: "user_6", Op: domain.TxOpMerge, Snapshot: []byte(`{"n":7}`), ParentHash: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", SchemaVersion: "v2"},
			hex:  "0a1a30314a42583751385a4a35563651304539593357324b344d32301095aa93a8a2ca9cc3181a0575736572732206757365725f3628044240303132333435363738396162636465663031323334353637383961626364656630313233343536373839616263646566303132333435363738396162636465664a02763232077b226e223a377d",
		},
		{
			name: "merge with a patch and every field",
			tx:   domain.Transaction{TxID: "01JBX7Q8ZJ5V6Q0E9Y3W2K4M1S", Timestamp: 1767225600523456789, Collection: "users", DocID: "user_3", Op: domain.TxOpMerge, Patch: []byte(`[{"op":"add","path":"/n","value":3}]`), ParentHash: "feedface00feedface00feedface00feedface00feedface00feedface00feed", SchemaVersion: "v2"},
			hex:  "0a1a30314a42583751385a4a35563651304539593357324b344d31531095a2b5e9a0ca9cc3181a0575736572732206757365725f3328044240666565646661636530306665656466616365303066656564666163653030666565646661636530306665656466616365303066656564666163653030666565644a0276323a245b7b226f70223a22616464222c2270617468223a222f6e222c2276616c7565223a337d5d",
		},
		{
			name: "negative timestamp",
			tx:   domain.Transaction{TxID: "01JBX7Q8ZJ5V6Q0E9Y3W2K4M1T", Timestamp: -1, Collection: "users", DocID: "user_4", Op: domain.TxOpPut, Snapshot: []byte(`{}`)},
			hex:  "0a1a30314a42583751385a4a35563651304539593357324b344d315410ffffffffffffffffff011a0575736572732206757365725f34280132027b7d",
		},
		{
			name: "largest timestamp, delete with a schema version",
			tx:   domain.Transaction{TxID: "01JBX7Q8ZJ5V6Q0E9Y3W2K4M1V", Timestamp: math.MaxInt64, Collection: "users", DocID: "user_5", Op: domain.TxOpDelete, SchemaVersion: "v3"},
			hex:  "0a1a30314a42583751385a4a35563651304539593357324b344d315610ffffffffffffffff7f1a0575736572732206757365725f3528034a027633",
		},
		{
			name: "smallest timestamp, strings that are not ASCII, payload that is not text",
			tx:   domain.Transaction{TxID: "01JBX7Q8ZJ5V6Q0E9Y3W2K4M1W", Timestamp: math.MinInt64, Collection: "caf\u00e9 \u65e5\u672c", DocID: "id/with/slash \U0001F600", Op: domain.TxOpPut, Snapshot: []byte{0x00, 0xff, 0x80, 0x0a}},
			hex:  "0a1a30314a42583751385a4a35563651304539593357324b344d315710808080808080808080011a0c636166c3a920e697a5e69cac221269642f776974682f736c61736820f09f98802801320400ff800a",
		},
		{
			name: "smallest put",
			tx:   minimalPut(),
			hex:  minimalPutHex,
		},
		{
			name: "smallest delete",
			tx:   domain.Transaction{TxID: "t", Timestamp: 1, Collection: "c", DocID: "d", Op: domain.TxOpDelete},
			hex:  "0a017410011a01632201642803",
		},
	}
}

// TestWireSchema pins the protobuf schema the generated code carries: the
// message ledgerdb.v3.Transaction with its nine fields, their numbers, names
// and types, the two payload fields as members of the oneof "payload", and
// the five values of the Op enum. Plain fields have no presence (proto3), so
// an empty string or a zero is not written; the oneof members have it. Field
// numbers and types are the format of every stored transaction, so this is
// the test that names the cause when tx.proto is edited or tx.pb.go is
// generated again from another schema: a renumbered or retyped field would
// make old transactions decode into the wrong fields, mostly without an
// error.
func TestWireSchema(t *testing.T) {
	type field struct {
		number   int
		name     string
		kind     string
		oneof    string
		presence bool
	}
	wantFields := []field{
		{1, "tx_id", "string", "", false},
		{2, "timestamp", "int64", "", false},
		{3, "collection", "string", "", false},
		{4, "doc_id", "string", "", false},
		{5, "op", "enum", "", false},
		{6, "snapshot", "bytes", "payload", true},
		{7, "patch", "bytes", "payload", true},
		{8, "parent_hash", "string", "", false},
		{9, "schema_version", "string", "", false},
	}

	desc := (&Transaction{}).ProtoReflect().Descriptor()
	if got, want := string(desc.FullName()), "ledgerdb.v3.Transaction"; got != want {
		t.Errorf("message name = %q, want %q", got, want)
	}
	fields := desc.Fields()
	gotFields := make([]field, 0, fields.Len())
	for i := 0; i < fields.Len(); i++ {
		f := fields.Get(i)
		oneof := ""
		if o := f.ContainingOneof(); o != nil {
			oneof = string(o.Name())
		}
		gotFields = append(gotFields, field{int(f.Number()), string(f.Name()), f.Kind().String(), oneof, f.HasPresence()})
	}
	if !reflect.DeepEqual(gotFields, wantFields) {
		t.Errorf("fields = %+v\nwant     %+v", gotFields, wantFields)
	}

	wantValues := map[string]int32{"UNKNOWN": 0, "PUT": 1, "PATCH": 2, "DELETE": 3, "MERGE": 4}
	wantNames := map[int32]string{0: "UNKNOWN", 1: "PUT", 2: "PATCH", 3: "DELETE", 4: "MERGE"}
	if !reflect.DeepEqual(Transaction_Op_value, wantValues) {
		t.Errorf("Transaction_Op_value = %v, want %v", Transaction_Op_value, wantValues)
	}
	if !reflect.DeepEqual(Transaction_Op_name, wantNames) {
		t.Errorf("Transaction_Op_name = %v, want %v", Transaction_Op_name, wantNames)
	}
	if got, want := string(Transaction_PUT.Descriptor().FullName()), "ledgerdb.v3.Transaction.Op"; got != want {
		t.Errorf("enum name = %q, want %q", got, want)
	}
	constants := []struct {
		name string
		got  Transaction_Op
		want int32
	}{
		{"Transaction_UNKNOWN", Transaction_UNKNOWN, 0},
		{"Transaction_PUT", Transaction_PUT, 1},
		{"Transaction_PATCH", Transaction_PATCH, 2},
		{"Transaction_DELETE", Transaction_DELETE, 3},
		{"Transaction_MERGE", Transaction_MERGE, 4},
	}
	for _, c := range constants {
		if int32(c.got) != c.want {
			t.Errorf("%s = %d, want %d", c.name, c.got, c.want)
		}
	}
}

// TestRoundTripEveryOperationWithEveryField pins that Encode and Decode are
// inverse for every operation carrying every field it can carry: the decoded
// transaction equals the encoded one field by field, an absent payload comes
// back as nil, and the Encoder and Decoder types the use cases hold give the
// same bytes and values as the package functions. A refactor that dropped a
// field from the mapping (the schema version, say), mapped an operation to
// the wrong enum value, or made the types diverge from the functions would
// lose data on every write or read.
func TestRoundTripEveryOperationWithEveryField(t *testing.T) {
	for _, tc := range shapes() {
		t.Run(tc.name, func(t *testing.T) {
			data, err := Encoder{}.Encode(tc.tx)
			if err != nil {
				t.Fatalf("Encode error = %v", err)
			}
			got, err := Decoder{}.Decode(data)
			if err != nil {
				t.Fatalf("Decode error = %v", err)
			}
			if !reflect.DeepEqual(got, tc.tx) {
				t.Fatalf("round trip = %+v, want %+v", got, tc.tx)
			}

			viaType, err := Encoder{}.Encode(tc.tx)
			if err != nil {
				t.Fatalf("Encoder.Encode error = %v", err)
			}
			if !bytes.Equal(viaType, data) {
				t.Fatalf("Encoder.Encode = %x, Encode = %x", viaType, data)
			}
			gotViaType, err := Decoder{}.Decode(data)
			if err != nil {
				t.Fatalf("Decoder.Decode error = %v", err)
			}
			if !reflect.DeepEqual(gotViaType, tc.tx) {
				t.Fatalf("Decoder.Decode = %+v, want %+v", gotViaType, tc.tx)
			}
		})
	}
}

// TestEncodeBytesBeyondTheGoldenFile pins the stored bytes of shapes that
// golden_test.go does not cover. A negative timestamp is a ten byte varint
// (int64, not zigzag), the payload of a merge is written after fields 8 and 9
// like any other payload, strings and payloads are written as their bytes,
// and empty fields are left out. The hash of a transaction is the SHA-256 of
// these bytes, so a refactor that changed the field types, the order or the
// encoder options would give new hashes to transactions of these shapes.
func TestEncodeBytesBeyondTheGoldenFile(t *testing.T) {
	for _, tc := range shapes() {
		t.Run(tc.name, func(t *testing.T) {
			data, err := Encoder{}.Encode(tc.tx)
			if err != nil {
				t.Fatalf("Encode error = %v", err)
			}
			if got := hex.EncodeToString(data); got != tc.hex {
				t.Fatalf("Encode =\n%s\nwant\n%s", got, tc.hex)
			}
			got, err := Decoder{}.Decode(fromHex(t, tc.hex))
			if err != nil {
				t.Fatalf("Decode error = %v", err)
			}
			if !reflect.DeepEqual(got, tc.tx) {
				t.Fatalf("Decode = %+v, want %+v", got, tc.tx)
			}
		})
	}
}

// TestEncodeTreatsEmptyPayloadsAsAbsent pins that a payload slice without
// bytes is the same as no payload: a delete with empty, non-nil slices
// encodes to the bytes of a plain delete and decodes with nil payloads, and a
// put whose snapshot has no bytes is refused. A refactor that wrote an empty
// payload field for a non-nil slice would change the bytes, and so the hash,
// of deletes built that way.
func TestEncodeTreatsEmptyPayloadsAsAbsent(t *testing.T) {
	plain := domain.Transaction{TxID: "t", Timestamp: 1, Collection: "c", DocID: "d", Op: domain.TxOpDelete}
	empty := plain
	empty.Snapshot, empty.Patch = []byte{}, []byte{}

	data, err := Encoder{}.Encode(empty)
	if err != nil {
		t.Fatalf("Encode error = %v", err)
	}
	if got, want := hex.EncodeToString(data), "0a017410011a01632201642803"; got != want {
		t.Fatalf("Encode = %s, want %s", got, want)
	}
	got, err := Decoder{}.Decode(data)
	if err != nil {
		t.Fatalf("Decode error = %v", err)
	}
	if !reflect.DeepEqual(got, plain) {
		t.Fatalf("Decode = %#v, want nil payloads as in %#v", got, plain)
	}

	put := minimalPut()
	put.Snapshot = []byte{}
	if data, err := (Encoder{}).Encode(put); data != nil || err != domain.ErrMissingPayload {
		t.Fatalf("Encode of a put with an empty snapshot = %x, %v; want nil, ErrMissingPayload", data, err)
	}
}

// TestEncodeRunsTheDomainValidationFirst pins the validation of Encode: it is
// domain.Transaction.Validate, and its error comes back as it is, the
// sentinel itself and not a wrapper, with no bytes. An operation outside the
// four known ones is therefore domain.ErrInvalidOp, "invalid tx op"; the
// encoder has no error of its own for an operation (it once had one,
// "invalid tx op: <op>", that nothing could reach), because the validation
// refuses the operation first. A refactor that wrapped these
// errors ("encode txv3: ..."), validated in another order, or skipped the
// validation would change the error text of the write commands, or let a
// transaction without id or payload reach the store.
func TestEncodeRunsTheDomainValidationFirst(t *testing.T) {
	with := func(change func(*domain.Transaction)) domain.Transaction {
		tx := minimalPut()
		change(&tx)
		return tx
	}
	tests := []struct {
		name string
		tx   domain.Transaction
		want error
	}{
		{"zero transaction", domain.Transaction{}, domain.ErrTxIDRequired},
		{"no id", with(func(tx *domain.Transaction) { tx.TxID = "" }), domain.ErrTxIDRequired},
		{"no timestamp", with(func(tx *domain.Transaction) { tx.Timestamp = 0 }), domain.ErrTimestampRequired},
		{"no collection", with(func(tx *domain.Transaction) { tx.Collection = "" }), domain.ErrCollectionRequired},
		{"no document id", with(func(tx *domain.Transaction) { tx.DocID = "" }), domain.ErrDocIDRequired},
		{"unknown operation", with(func(tx *domain.Transaction) { tx.Op = domain.TxOpUnknown }), domain.ErrInvalidOp},
		{"operation out of range", with(func(tx *domain.Transaction) { tx.Op = domain.TxOp(5) }), domain.ErrInvalidOp},
		{"negative operation", with(func(tx *domain.Transaction) { tx.Op = domain.TxOp(-1) }), domain.ErrInvalidOp},
		{"put without snapshot", with(func(tx *domain.Transaction) { tx.Snapshot = nil }), domain.ErrMissingPayload},
		{"put with a patch instead", with(func(tx *domain.Transaction) { tx.Snapshot, tx.Patch = nil, []byte("p") }), domain.ErrMissingPayload},
		{"patch without patch", with(func(tx *domain.Transaction) { tx.Op, tx.Snapshot = domain.TxOpPatch, nil }), domain.ErrMissingPayload},
		{"merge without payload", with(func(tx *domain.Transaction) { tx.Op, tx.Snapshot = domain.TxOpMerge, nil }), domain.ErrMissingPayload},
		{"delete with a snapshot", with(func(tx *domain.Transaction) { tx.Op = domain.TxOpDelete }), domain.ErrUnexpectedPayload},
		{"two payloads", with(func(tx *domain.Transaction) { tx.Patch = []byte("p") }), domain.ErrMultiplePayloads},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			data, err := Encoder{}.Encode(tc.tx)
			if err != tc.want {
				t.Fatalf("Encode error = %v, want %v itself", err, tc.want)
			}
			if data != nil {
				t.Fatalf("Encode = %x with an error, want nil", data)
			}
			data, err = Encoder{}.Encode(tc.tx)
			if err != tc.want || data != nil {
				t.Fatalf("Encoder.Encode = %x, %v; want nil, %v itself", data, err, tc.want)
			}
		})
	}
	if got := domain.ErrInvalidOp.Error(); got != "invalid tx op" {
		t.Fatalf("ErrInvalidOp = %q, want %q", got, "invalid tx op")
	}
}

// TestEncodeRejectsStringsThatAreNotUTF8 pins the one failure of Encode that
// the domain validation lets through: tx_id, collection, doc_id, parent_hash
// and schema_version are protobuf strings, and protobuf refuses to write one
// that is not valid UTF-8. The error is protobuf-go's "string field contains
// invalid UTF-8", returned as it is (no prefix; it matches proto.Error and no
// domain sentinel). The payloads are bytes and may hold anything.
//
// Two things here look like bugs. The domain validation does not check the
// strings, so a caller's mistake surfaces as a failure of the encoder:
// `doc put` with a document id that is not UTF-8 ends with "Error (internal):
// string field contains invalid UTF-8" and exit 1, not with a validation
// error. And the bytes written before the failure come back together with the
// error, a non-nil, partial encoding, where every other failure returns nil.
// Both are pinned so that a refactor that wraps the error, classifies it, or
// returns nil does it on purpose.
func TestEncodeRejectsStringsThatAreNotUTF8(t *testing.T) {
	const notUTF8 = "\xff\xfe"
	tests := []struct {
		name   string
		change func(*domain.Transaction)
	}{
		{"tx id", func(tx *domain.Transaction) { tx.TxID = notUTF8 }},
		{"collection", func(tx *domain.Transaction) { tx.Collection = notUTF8 }},
		{"document id", func(tx *domain.Transaction) { tx.DocID = notUTF8 }},
		{"parent hash", func(tx *domain.Transaction) { tx.ParentHash = notUTF8 }},
		{"schema version", func(tx *domain.Transaction) { tx.SchemaVersion = notUTF8 }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tx := minimalPut()
			tc.change(&tx)
			if err := tx.Validate(); err != nil {
				t.Fatalf("the domain validation refused it first: %v", err)
			}
			data, err := Encoder{}.Encode(tx)
			if err == nil {
				t.Fatalf("Encode = %x, nil; want an error", data)
			}
			if got, want := err.Error(), "string field contains invalid UTF-8"; got != want {
				t.Errorf("error = %q, want %q", got, want)
			}
			if !errors.Is(err, proto.Error) {
				t.Errorf("errors.Is(err, proto.Error) = false for %#v", err)
			}
			for _, sentinel := range domainSentinels() {
				if errors.Is(err, sentinel) {
					t.Errorf("the error matches the domain error %q; today it matches none", sentinel)
				}
			}
			if data == nil {
				t.Errorf("Encode returned nil bytes with the error; today it returns the partial encoding")
			}
		})
	}
}

// TestDecodeRejectsBytesThatAreNotAMessage pins the error for bytes that are
// not a protobuf message, are cut off, or hold a string that is not UTF-8:
// the zero transaction and "decode txv3: " followed by protobuf-go's error,
// which stays wrapped (errors.Is matches proto.Error) and matches none of the
// domain's validation errors. `inspect` and the integrity checks print this
// text for a damaged transaction file, so a refactor that changed the prefix,
// flattened the cause, classified the error as a mistake of the caller, or
// returned a partly filled transaction with it would change how damage is
// reported.
func TestDecodeRejectsBytesThatAreNotAMessage(t *testing.T) {
	const parseError = "decode txv3: proto: cannot parse invalid wire-format data"
	tests := []struct {
		name string
		data []byte
		want string
	}{
		{"text", []byte("not a transaction"), parseError},
		{"an invalid tag", []byte{0xff, 0xff, 0xff, 0xff}, parseError},
		{"field number zero", []byte{0x00}, parseError},
		{"a message cut in the middle of a string", fromHex(t, minimalPutHex[:4]), parseError},
		{"a message cut in the middle of the payload", fromHex(t, minimalPutHex[:len(minimalPutHex)-2]), parseError},
		{"a message followed by half a tag", fromHex(t, minimalPutHex+"ff"), parseError},
		{"a timestamp varint that is too long", fromHex(t, "10ffffffffffffffffffff012801"), parseError},
		{"a tx id that is not UTF-8", fromHex(t, "0a02fffe2801"), "decode txv3: string field contains invalid UTF-8"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			for _, decode := range []func([]byte) (domain.Transaction, error){Decoder{}.Decode, Decoder{}.Decode} {
				got, err := decode(tc.data)
				if err == nil {
					t.Fatalf("Decode = %+v, nil; want an error", got)
				}
				if text := plainSpaces(err.Error()); text != tc.want {
					t.Errorf("error = %q, want %q", text, tc.want)
				}
				if !errors.Is(err, proto.Error) {
					t.Errorf("errors.Is(err, proto.Error) = false for %#v", err)
				}
				for _, sentinel := range domainSentinels() {
					if errors.Is(err, sentinel) {
						t.Errorf("the error matches the domain error %q; today it matches none", sentinel)
					}
				}
				if !reflect.DeepEqual(got, domain.Transaction{}) {
					t.Errorf("Decode = %+v with an error, want the zero transaction", got)
				}
			}
		})
	}
}

// TestDecodeRejectsAMissingOrUnknownOperation pins the only check Decode adds
// to protobuf's own: the op field must be one of the four operations. Empty
// input is a valid, empty protobuf message, so it fails here and not as a
// parse error, with "invalid proto op: UNKNOWN"; an enum number that is not
// defined is printed as the number. The error has no "decode txv3: " prefix,
// wraps nothing, and is not domain.ErrInvalidOp, which Encode returns for the
// same mistake: the two directions disagree, and that is pinned as it is. The
// difference shows: the CLI turns domain.ErrInvalidOp into a validation error
// (exit 2), so a stored transaction with an unknown operation is an internal
// error (exit 1) only because this error does not match it. A refactor that
// unified the two, or gave empty input its own error, would change what
// `inspect` prints for an empty or foreign file, and the exit code.
func TestDecodeRejectsAMissingOrUnknownOperation(t *testing.T) {
	tests := []struct {
		name string
		data []byte
		want string
	}{
		{"nil input", nil, "invalid proto op: UNKNOWN"},
		{"empty input", []byte{}, "invalid proto op: UNKNOWN"},
		{"fields but no op", fromHex(t, "0a017410011a0163220164320173"), "invalid proto op: UNKNOWN"},
		{"op 0 written out", fromHex(t, "2800"), "invalid proto op: UNKNOWN"},
		{"op 5", fromHex(t, "2805"), "invalid proto op: 5"},
		{"op 99", fromHex(t, "2863"), "invalid proto op: 99"},
		{"op -1", fromHex(t, "28ffffffffffffffffff01"), "invalid proto op: -1"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			for _, decode := range []func([]byte) (domain.Transaction, error){Decoder{}.Decode, Decoder{}.Decode} {
				got, err := decode(tc.data)
				if err == nil {
					t.Fatalf("Decode = %+v, nil; want an error", got)
				}
				if err.Error() != tc.want {
					t.Errorf("error = %q, want %q", err, tc.want)
				}
				for _, sentinel := range domainSentinels() {
					if errors.Is(err, sentinel) {
						t.Errorf("the error matches the domain error %q; today it matches none", sentinel)
					}
				}
				if errors.Is(err, proto.Error) {
					t.Errorf("the error matches proto.Error; today it does not")
				}
				if !reflect.DeepEqual(got, domain.Transaction{}) {
					t.Errorf("Decode = %+v with an error, want the zero transaction", got)
				}
			}
		})
	}
}

// TestDecodeIgnoresUnknownFields pins forward compatibility: fields a newer
// writer might add (here field 15 as a varint and field 100 as bytes), and a
// known field written with the wrong wire type, are skipped without an error.
// They are also lost: the decoded transaction has no room for them, so
// encoding it again gives the bytes without them and another hash. A refactor
// that rejected unknown fields would make this release unable to read a
// repository touched by a newer one; one that tried to carry them along would
// change the bytes of re-encoded transactions.
func TestDecodeIgnoresUnknownFields(t *testing.T) {
	tests := []struct {
		name string
		hex  string
	}{
		{"an unknown varint field after the message", minimalPutHex + "7801"},
		{"an unknown bytes field after the message", minimalPutHex + "a20603616263"},
		{"an unknown field before the message", "7801" + minimalPutHex},
		{"field 1 as a varint before the real one", "0801" + minimalPutHex},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Decoder{}.Decode(fromHex(t, tc.hex))
			if err != nil {
				t.Fatalf("Decode error = %v", err)
			}
			if !reflect.DeepEqual(got, minimalPut()) {
				t.Fatalf("Decode = %+v, want %+v", got, minimalPut())
			}
			again, err := Encoder{}.Encode(got)
			if err != nil {
				t.Fatalf("Encode error = %v", err)
			}
			if got := hex.EncodeToString(again); got != minimalPutHex {
				t.Fatalf("encoded again = %s, want %s (without the unknown field)", got, minimalPutHex)
			}
		})
	}
}

// TestDecodeDoesNotValidate pins that Decode maps what is on the wire and
// checks nothing but the operation. A message with only an op decodes to a
// transaction without id, timestamp or payload; a delete may carry a payload;
// when both payload fields are present the last one wins (they are a oneof);
// a payload field without bytes comes back as an empty, non-nil slice; a
// field written twice keeps the last value. Encode would refuse most of these
// transactions, so Decode accepts more than Encode writes. Readers rely on
// that to open whatever is in the repository and judge it afterwards, so a
// refactor that called Validate in Decode would turn transactions that read
// today into errors.
func TestDecodeDoesNotValidate(t *testing.T) {
	tests := []struct {
		name        string
		hex         string
		want        domain.Transaction
		wantInvalid error // what Validate says about the decoded transaction
	}{
		{"only an op", "2801", domain.Transaction{Op: domain.TxOpPut}, domain.ErrTxIDRequired},
		{"a put without payload", "0a017410011a01632201642801", domain.Transaction{TxID: "t", Timestamp: 1, Collection: "c", DocID: "d", Op: domain.TxOpPut}, domain.ErrMissingPayload},
		{"a delete with a snapshot", "0a017410011a01632201642803320173", domain.Transaction{TxID: "t", Timestamp: 1, Collection: "c", DocID: "d", Op: domain.TxOpDelete, Snapshot: []byte("s")}, domain.ErrUnexpectedPayload},
		{"snapshot then patch: the patch wins", "0a017410011a016322016428013201613a0162", domain.Transaction{TxID: "t", Timestamp: 1, Collection: "c", DocID: "d", Op: domain.TxOpPut, Patch: []byte("b")}, domain.ErrMissingPayload},
		{"patch then snapshot: the snapshot wins", "0a017410011a016322016428013a0162320161", domain.Transaction{TxID: "t", Timestamp: 1, Collection: "c", DocID: "d", Op: domain.TxOpPut, Snapshot: []byte("a")}, nil},
		{"a snapshot field without bytes", "0a017410011a016322016428013200", domain.Transaction{TxID: "t", Timestamp: 1, Collection: "c", DocID: "d", Op: domain.TxOpPut, Snapshot: []byte{}}, domain.ErrMissingPayload},
		{"a patch field without bytes", "0a017410011a016322016428023a00", domain.Transaction{TxID: "t", Timestamp: 1, Collection: "c", DocID: "d", Op: domain.TxOpPatch, Patch: []byte{}}, domain.ErrMissingPayload},
		{"the tx id twice: the last wins", "0a01610a016210011a01632201642803", domain.Transaction{TxID: "b", Timestamp: 1, Collection: "c", DocID: "d", Op: domain.TxOpDelete}, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Decoder{}.Decode(fromHex(t, tc.hex))
			if err != nil {
				t.Fatalf("Decode error = %v", err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("Decode = %#v, want %#v", got, tc.want)
			}
			if err := got.Validate(); err != tc.wantInvalid {
				t.Fatalf("Validate of the decoded transaction = %v, want %v", err, tc.wantInvalid)
			}
		})
	}
}

// TestCodecDoesNotShareMemoryWithItsCaller pins that neither direction keeps
// a reference to its argument: the encoded bytes do not change when the
// transaction's payload is overwritten afterwards, Encode leaves the
// transaction as it was, and the decoded transaction does not change when the
// input buffer is overwritten. The read path is hot and its callers may reuse
// the buffer a blob was read into, so a refactor that decoded without copying
// (a hand-written reader that returns slices of its input, say) would hand
// out payloads that change under the caller.
func TestCodecDoesNotShareMemoryWithItsCaller(t *testing.T) {
	tx := domain.Transaction{TxID: "t", Timestamp: 1, Collection: "c", DocID: "d", Op: domain.TxOpPut, Snapshot: []byte("snapshot"), ParentHash: "p", SchemaVersion: "v"}
	want := domain.Transaction{TxID: "t", Timestamp: 1, Collection: "c", DocID: "d", Op: domain.TxOpPut, Snapshot: []byte("snapshot"), ParentHash: "p", SchemaVersion: "v"}

	data, err := Encoder{}.Encode(tx)
	if err != nil {
		t.Fatalf("Encode error = %v", err)
	}
	if !reflect.DeepEqual(tx, want) {
		t.Fatalf("Encode changed its argument to %+v", tx)
	}
	encoded := hex.EncodeToString(data)
	for i := range tx.Snapshot {
		tx.Snapshot[i] = 'X'
	}
	if got := hex.EncodeToString(data); got != encoded {
		t.Fatalf("the encoded bytes changed with the transaction: %s, was %s", got, encoded)
	}

	got, err := Decoder{}.Decode(data)
	if err != nil {
		t.Fatalf("Decode error = %v", err)
	}
	for i := range data {
		data[i] = 0
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the decoded transaction changed with the input buffer: %+v, want %+v", got, want)
	}
}

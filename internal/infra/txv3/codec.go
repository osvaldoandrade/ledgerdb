// Package txv3 is the codec of TxV3, the stored form of a transaction: the
// protobuf message ledgerdb.v3.Transaction of tx.proto. Encode turns a
// domain.Transaction into the bytes LedgerDB writes to a document's stream
// and state entry; Decode turns them back.
//
// Invariants: the bytes are part of the storage contract. A transaction's
// hash is the SHA-256 of its TxV3 bytes, and the next transaction of the
// document carries that hash as its ParentHash, so the field numbers and
// types of tx.proto, and the bytes Encode writes for a given transaction,
// never change: the golden and characterization tests pin them, and a
// differential fuzz test holds Encode to protobuf-go's deterministic output.
// tx.pb.go is generated from tx.proto by protoc-gen-go and is never edited by
// hand.
//
// The two directions are deliberately unequal: Encode writes only what
// domain.Transaction.Validate accepts, Decode reads whatever is stored and
// checks only the operation, so a reader can open a damaged or foreign
// transaction and judge it itself. Encode writes the fields itself
// (protowire), in a fixed order; Decode parses with protobuf-go.
//
// Errors: Encode returns Validate's sentinels as they are; Decode wraps
// protobuf's errors as "decode txv3: <cause>". See each function.
//
// Concurrency: nothing in the package holds state; every function and value
// is safe for concurrent use.
package txv3

import (
	"fmt"
	"unicode/utf8"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// Encoder is Encode as a value, for the use cases that take the encoder as a
// port (doc.Encoder, maintenance.Encoder).
//
// Concurrency: the zero value is ready and holds nothing, so one value may
// serve any number of goroutines.
// Why both a type and a function: a port needs a value with a method, and
// the git adapter, which is no use case, calls the function directly.
type Encoder struct{}

// Encode is the package function Encode, as a method of the port.
//
// Time: O(n) | Space: O(n), as Encode.
func (Encoder) Encode(tx domain.Transaction) ([]byte, error) { return Encode(tx) }

// Decoder is Decode as a value, for the use cases that take the decoder as a
// port (doc.Decoder, chain.Decoder, index.Decoder and their kin).
//
// Concurrency: as Encoder, it holds nothing and is safe for concurrent use.
type Decoder struct{}

// Decode is the package function Decode, as a method of the port.
//
// Time: O(n) | Space: O(n), as Decode.
func (Decoder) Decode(data []byte) (domain.Transaction, error) { return Decode(data) }

// Encode returns the TxV3 bytes of tx, the bytes LedgerDB stores and hashes.
//
// Requires: nothing; tx goes through domain.Transaction.Validate first, so
// only a valid transaction reaches the encoder.
// Guarantees: one transaction always gives the same bytes, so the same
// hash: fields in number order with the payload oneof (fields 6 and 7)
// written after fields 8 and 9, as protobuf-go writes a oneof; an empty
// string or a zero number is left out (plain proto3 fields have no
// presence), and a payload without bytes sets no oneof member, so an empty,
// non-nil payload encodes as no payload. Without an error the result is one
// allocation of exactly its length, and it shares no memory with tx.
// Errors: the sentinel Validate returns, unwrapped and with nil bytes
// (domain.ErrTxIDRequired, ErrTimestampRequired, ErrCollectionRequired,
// ErrDocIDRequired, ErrInvalidOp, ErrMissingPayload, ErrUnexpectedPayload,
// ErrMultiplePayloads); "string field contains invalid UTF-8", protobuf-go's
// text, unwrapped (it matches proto.Error and no domain sentinel), when a
// string field is not UTF-8, which Validate does not check: the bytes up to
// and including that field then come back with the error, as protobuf-go
// returns them.
// Concurrency: no shared state; safe from any goroutine.
// Why Validate's errors stay unwrapped: the CLI reports a sentinel of the
// domain as the caller's mistake (exit 2) and prints its text, which a
// prefix would change.
// Why the fields are written here and not by proto.Marshal: protobuf-go does
// not promise that its deterministic output stays the same from one release
// to the next, and every stored hash rests on these bytes; written here, the
// order and the encoding belong to this file, which the tests hold to the
// bytes protobuf-go wrote when the stored transactions were made. It also
// saves the message and the oneof wrapper protobuf-go needs, two allocations
// of every write.
//
// Time: O(n) | Space: O(n), where n is the size of the encoded transaction.
func Encode(tx domain.Transaction) ([]byte, error) {
	if err := tx.Validate(); err != nil {
		return nil, err
	}
	payload, payloadField := tx.Snapshot, protowire.Number(6)
	if len(payload) == 0 {
		payload, payloadField = tx.Patch, 7
	}
	ts, op := uint64(tx.Timestamp), uint64(wireOp(tx.Op))
	w := writer{buf: make([]byte, 0, sizeLen(len(tx.TxID))+sizeVarint(ts)+sizeLen(len(tx.Collection))+
		sizeLen(len(tx.DocID))+sizeVarint(op)+sizeLen(len(tx.ParentHash))+sizeLen(len(tx.SchemaVersion))+
		sizeLen(len(payload)))}
	// The field numbers of tx.proto, in the order protobuf-go writes them.
	w.str(1, tx.TxID)
	w.varint(2, ts)
	w.str(3, tx.Collection)
	w.str(4, tx.DocID)
	w.varint(5, op)
	w.str(8, tx.ParentHash)
	w.str(9, tx.SchemaVersion)
	w.bytes(payloadField, payload)
	return w.buf, w.err
}

// sizeLen returns the encoded size of a length-delimited field (string or
// bytes) whose value has n bytes: nothing for an empty value, which Encode
// leaves out, else the tag, the length and the value. Every field number of
// tx.proto is below 16, so every tag is one byte.
func sizeLen(n int) int {
	if n == 0 {
		return 0
	}
	return 1 + protowire.SizeBytes(n)
}

// sizeVarint returns the encoded size of a varint field holding v: nothing
// for zero, which Encode leaves out, else the one-byte tag and the varint.
func sizeVarint(v uint64) int {
	if v == 0 {
		return 0
	}
	return 1 + protowire.SizeVarint(v)
}

// writer appends the fields of one TxV3 message to buf, in the order of the
// calls, and stops at the first string that is not UTF-8, as protobuf-go
// does: err then holds the error and buf the bytes up to and including that
// field, and every later call writes nothing.
//
// Concurrency: a value of one call of Encode, never shared.
type writer struct {
	buf []byte // the message so far; Encode sizes it so that no append grows it
	err error  // errInvalidUTF8 once a string failed; nil until then
}

// str appends string field num holding s, unless s is empty (a plain proto3
// field has no presence) or an earlier field failed. Like protobuf-go, it
// writes the field before it checks it, so a string that is not UTF-8 is in
// buf when err reports it.
//
// Time: O(len(s)) | Space: O(1) beyond buf.
func (w *writer) str(num protowire.Number, s string) {
	if w.err != nil || s == "" {
		return
	}
	w.buf = protowire.AppendString(protowire.AppendTag(w.buf, num, protowire.BytesType), s)
	if !utf8.ValidString(s) {
		w.err = errInvalidUTF8{}
	}
}

// varint appends varint field num holding v, unless v is zero (a plain
// proto3 field has no presence) or an earlier field failed. A negative int64
// or enum value comes as its two's complement, ten bytes on the wire, as
// protobuf-go writes it (int64 and enum, not zigzag).
//
// Time: O(1) | Space: O(1) beyond buf.
func (w *writer) varint(num protowire.Number, v uint64) {
	if w.err != nil || v == 0 {
		return
	}
	w.buf = protowire.AppendVarint(protowire.AppendTag(w.buf, num, protowire.VarintType), v)
}

// bytes appends bytes field num holding b, the payload member of the oneof,
// unless b is empty (Encode sets no member then) or an earlier field failed.
// Bytes are not checked: a payload may hold anything.
//
// Time: O(len(b)) | Space: O(1) beyond buf.
func (w *writer) bytes(num protowire.Number, b []byte) {
	if w.err != nil || len(b) == 0 {
		return
	}
	w.buf = protowire.AppendBytes(protowire.AppendTag(w.buf, num, protowire.BytesType), b)
}

// errInvalidUTF8 is the error of a string field that is not UTF-8, as
// protobuf-go reports it: the same text, wrapping proto.Error like its own
// error does, so errors.Is(err, proto.Error) matches and no domain sentinel
// does.
type errInvalidUTF8 struct{}

// Error returns protobuf-go's text for the error, which has no "proto:"
// prefix.
func (errInvalidUTF8) Error() string { return "string field contains invalid UTF-8" }

// Unwrap returns proto.Error, the sentinel every error of protobuf-go
// matches.
func (errInvalidUTF8) Unwrap() error { return proto.Error }

// Decode returns the transaction that data, TxV3 bytes, holds.
//
// Guarantees: every field comes back as stored and only the operation is
// checked, so a transaction Validate would refuse (no id, a delete with a
// payload) decodes; fields this release does not know, which a newer writer
// might add, are skipped and lost; a payload field without bytes comes back
// empty and not nil; of two payload fields the last one wins; the result
// shares no memory with data, so the caller may reuse its buffer.
// Errors: "decode txv3: <cause>", protobuf-go's error wrapped (it matches
// proto.Error), for bytes that are not a TxV3 message; "invalid proto op:
// <op>" for an operation that is missing (UNKNOWN; empty input is a valid,
// empty message) or that tx.proto does not define (printed as its number).
// The second wraps nothing and is not domain.ErrInvalidOp, which Encode
// returns for the same mistake: the CLI reports that sentinel as the
// caller's mistake (exit 2), so a stored transaction with an unknown
// operation reports as an internal error (exit 1), and the
// characterization tests pin that difference. With an error, the result is
// the zero transaction.
// Concurrency: no shared state; safe from any goroutine.
//
// Time: O(n) | Space: O(n), where n is len(data).
func Decode(data []byte) (domain.Transaction, error) {
	var pb Transaction
	if err := proto.Unmarshal(data, &pb); err != nil {
		return domain.Transaction{}, fmt.Errorf("decode txv3: %w", err)
	}
	op, ok := domainOp(pb.Op)
	if !ok {
		return domain.Transaction{}, fmt.Errorf("invalid proto op: %v", pb.Op)
	}
	tx := domain.Transaction{
		TxID:          pb.TxId,
		Timestamp:     pb.Timestamp,
		Collection:    pb.Collection,
		DocID:         pb.DocId,
		Op:            op,
		ParentHash:    pb.ParentHash,
		SchemaVersion: pb.SchemaVersion,
	}
	switch p := pb.Payload.(type) {
	case *Transaction_Snapshot:
		tx.Snapshot = p.Snapshot
	case *Transaction_Patch:
		tx.Patch = p.Patch
	}
	return tx, nil
}

// ops pairs each domain operation with the value of tx.proto's Op enum that
// stores it: the one table wireOp and domainOp read, so the two directions
// cannot disagree. Read-only.
//
// Why pairs and not a conversion: the domain and tx.proto number the four
// operations alike, but each declares its own; the table states the pairing
// instead of resting on that coincidence.
var ops = [...]struct {
	op   domain.TxOp
	wire Transaction_Op
}{
	{domain.TxOpPut, Transaction_PUT},
	{domain.TxOpPatch, Transaction_PATCH},
	{domain.TxOpDelete, Transaction_DELETE},
	{domain.TxOpMerge, Transaction_MERGE},
}

// wireOp returns the TxV3 value of a domain operation.
//
// Requires: op.IsValid(), which Validate checked before Encode calls this;
// any other value maps to Transaction_UNKNOWN, which Decode refuses.
//
// Time: O(1), a scan of the four pairs | Space: O(1).
func wireOp(op domain.TxOp) Transaction_Op {
	for _, p := range ops {
		if p.op == op {
			return p.wire
		}
	}
	return Transaction_UNKNOWN
}

// domainOp returns the domain operation of a TxV3 value, the inverse of
// wireOp, and false for UNKNOWN or a number tx.proto does not define.
//
// Time: O(1), a scan of the four pairs | Space: O(1).
func domainOp(op Transaction_Op) (domain.TxOp, bool) {
	for _, p := range ops {
		if p.wire == op {
			return p.op, true
		}
	}
	return domain.TxOpUnknown, false
}

// Package txv3 is the codec of TxV3, the stored form of a transaction: the
// protobuf message ledgerdb.v3.Transaction of tx.proto. Encode turns a
// domain.Transaction into the bytes LedgerDB writes to a document's stream
// and state entry; Decode turns them back.
//
// Invariants: the bytes are part of the storage contract. A transaction's
// hash is the SHA-256 of its TxV3 bytes, and the next transaction of the
// document carries that hash as its ParentHash, so the field numbers and
// types of tx.proto, and the bytes Encode writes for a given transaction,
// never change: the golden and characterization tests pin them. tx.pb.go is
// generated from tx.proto by protoc-gen-go and is never edited by hand.
//
// The two directions are deliberately unequal: Encode writes only what
// domain.Transaction.Validate accepts, Decode reads whatever is stored and
// checks only the operation, so a reader can open a damaged or foreign
// transaction and judge it itself.
//
// Errors: Encode returns Validate's sentinels as they are; Decode wraps
// protobuf's errors as "decode txv3: <cause>". See each function.
//
// Concurrency: nothing in the package holds state; every function and value
// is safe for concurrent use.
package txv3

import (
	"fmt"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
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
// non-nil payload encodes as no payload. The result shares no memory with
// tx.
// Errors: the sentinel Validate returns, unwrapped and with nil bytes
// (domain.ErrTxIDRequired, ErrTimestampRequired, ErrCollectionRequired,
// ErrDocIDRequired, ErrInvalidOp, ErrMissingPayload, ErrUnexpectedPayload,
// ErrMultiplePayloads); protobuf-go's "string field contains invalid UTF-8",
// unwrapped (it matches proto.Error), when a string field is not UTF-8,
// which Validate does not check: the bytes written before the failure then
// come back with the error.
// Concurrency: no shared state; safe from any goroutine.
// Why Validate's errors stay unwrapped: the CLI reports a sentinel of the
// domain as the caller's mistake (exit 2) and prints its text, which a
// prefix would change.
//
// Time: O(n) | Space: O(n), where n is the size of the encoded transaction.
func Encode(tx domain.Transaction) ([]byte, error) {
	if err := tx.Validate(); err != nil {
		return nil, err
	}
	pb := &Transaction{
		TxId:          tx.TxID,
		Timestamp:     tx.Timestamp,
		Collection:    tx.Collection,
		DocId:         tx.DocID,
		Op:            wireOp(tx.Op),
		ParentHash:    tx.ParentHash,
		SchemaVersion: tx.SchemaVersion,
	}
	if len(tx.Snapshot) > 0 {
		pb.Payload = &Transaction_Snapshot{Snapshot: tx.Snapshot}
	} else if len(tx.Patch) > 0 {
		pb.Payload = &Transaction_Patch{Patch: tx.Patch}
	}
	return proto.MarshalOptions{Deterministic: true}.Marshal(pb)
}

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

// wireOp returns the TxV3 value of a domain operation.
//
// Requires: op.IsValid(), which Validate checked before Encode calls this;
// any other value maps to Transaction_UNKNOWN, which Decode refuses.
// Why a switch and not a conversion: the domain and tx.proto number the four
// operations alike, but each declares its own; the switch states the pairing
// instead of resting on that coincidence.
func wireOp(op domain.TxOp) Transaction_Op {
	switch op {
	case domain.TxOpPut:
		return Transaction_PUT
	case domain.TxOpPatch:
		return Transaction_PATCH
	case domain.TxOpDelete:
		return Transaction_DELETE
	case domain.TxOpMerge:
		return Transaction_MERGE
	}
	return Transaction_UNKNOWN
}

// domainOp returns the domain operation of a TxV3 value, the inverse of
// wireOp, and false for UNKNOWN or a number tx.proto does not define.
func domainOp(op Transaction_Op) (domain.TxOp, bool) {
	switch op {
	case Transaction_PUT:
		return domain.TxOpPut, true
	case Transaction_PATCH:
		return domain.TxOpPatch, true
	case Transaction_DELETE:
		return domain.TxOpDelete, true
	case Transaction_MERGE:
		return domain.TxOpMerge, true
	}
	return domain.TxOpUnknown, false
}

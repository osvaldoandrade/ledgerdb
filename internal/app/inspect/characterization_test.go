package inspect

// Characterization tests: they pin what InspectBlob returns today for a fixed
// transaction blob and for every way it can fail, so that a refactor of the
// package, or of how the CLI builds the service, cannot change what
// `ledgerdb inspect blob` prints. New helpers carry the prefix "char".

import (
	"context"
	"encoding/hex"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

// charObjectHash is a well-formed git object id (40 hex digits).
const charObjectHash = "8ab686eafeb1f44702738c8b0f24f2567c36da6d"

// charContextKey is the key of the value a test puts in its context, to
// recognise that context where a port receives it. An unexported type of its
// own cannot collide with the key of any other package.
type charContextKey struct{}

// charReader records what the service asks the blob store for. Like the
// store it stands for, it is bound to one repository, so no call names one.
// Like the other char fakes it takes no lock: one goroutine per fake.
type charReader struct {
	data  []byte
	err   error
	calls int
	ctx   context.Context
	hash  string
}

// ReadBlob counts the call, keeps its arguments and returns the scripted
// bytes and error.
func (r *charReader) ReadBlob(ctx context.Context, objectHash string) ([]byte, error) {
	r.calls++
	r.ctx, r.hash = ctx, objectHash
	return r.data, r.err
}

// charDecoder returns a scripted result and counts the calls. It is not
// fakes.Decoder, which records nothing: these tests check how often the
// decoder was called and with which bytes.
type charDecoder struct {
	tx    domain.Transaction
	err   error
	calls int
	data  []byte
}

// Decode counts the call, keeps data and returns the scripted transaction
// and error.
func (d *charDecoder) Decode(data []byte) (domain.Transaction, error) {
	d.calls++
	d.data = data
	return d.tx, d.err
}

// charHasher returns a fixed sum and counts the calls. It is not
// fakes.Hasher, for the reason charDecoder is not fakes.Decoder.
type charHasher struct {
	sum   string
	calls int
	data  []byte
}

// SumHex counts the call, keeps data and returns the scripted sum.
func (h *charHasher) SumHex(data []byte) string {
	h.calls++
	h.data = data
	return h.sum
}

// TestCharErrorTexts pins the text of the three errors of the package. The
// CLI prints them and maps them to exit codes by identity (ErrBlobNotFound is
// returned by the git adapter through this package), so a refactor must keep
// both the values and the words.
func TestCharErrorTexts(t *testing.T) {
	cases := []struct {
		err  error
		want string
	}{
		{ErrHashRequired, "hash is required"},
		{ErrInvalidHash, "invalid git object hash"},
		{ErrBlobNotFound, "blob not found"},
	}
	for _, tc := range cases {
		if got := tc.err.Error(); got != tc.want {
			t.Errorf("text %q, want %q", got, tc.want)
		}
	}
}

// TestCharInspectBlobDecodesFixedTransactions pins the complete result for
// one stored transaction of each op, read with the real TxV3 decoder and the
// real SHA-256 hasher: the object hash as given, the tx hash (the sha256 of
// the blob bytes, the value parent links use) and every decoded field. The
// bytes are the ones the TxV3 golden test pins, so the result is what
// `inspect blob` shows for a transaction written by any release.
func TestCharInspectBlobDecodesFixedTransactions(t *testing.T) {
	cases := []struct {
		name   string
		hex    string
		txHash string
		tx     domain.Transaction
	}{
		{
			name:   "put",
			hex:    "0a1a30314a42583751385a4a35563651304539593357324b344d314e10959ad7aa9fca9cc3181a0575736572732206757365725f3128014a02763132147b226e616d65223a22416461222c226e223a317d",
			txHash: "6e07e3b2e1373c3a532d36ad58a298bf0452f4b3b87d31a693c73095e454c1c4",
			tx:     domain.Transaction{TxID: "01JBX7Q8ZJ5V6Q0E9Y3W2K4M1N", Timestamp: 1767225600123456789, Collection: "users", DocID: "user_1", Op: domain.TxOpPut, Snapshot: []byte(`{"name":"Ada","n":1}`), SchemaVersion: "v1"},
		},
		{
			name:   "patch",
			hex:    "0a1a30314a42583751385a4a35563651304539593357324b344d31501095dcaeda9fca9cc3181a0575736572732206757365725f3128024240633066666565303063306666656530306330666665653030633066666565303063306666656530306330666665653030633066666565303063306666656530304a0276313a285b7b226f70223a227265706c616365222c2270617468223a222f6e222c2276616c7565223a327d5d",
			txHash: "9a109e4f6ae33ba141a6cf6b660195746b43de65ca2694f37d43a5cf34dee00c",
			tx:     domain.Transaction{TxID: "01JBX7Q8ZJ5V6Q0E9Y3W2K4M1P", Timestamp: 1767225600223456789, Collection: "users", DocID: "user_1", Op: domain.TxOpPatch, Patch: []byte(`[{"op":"replace","path":"/n","value":2}]`), ParentHash: "c0ffee00c0ffee00c0ffee00c0ffee00c0ffee00c0ffee00c0ffee00c0ffee00", SchemaVersion: "v1"},
		},
		{
			name:   "delete",
			hex:    "0a1a30314a42583751385a4a35563651304539593357324b344d315110959e868aa0ca9cc3181a0575736572732206757365725f312803424064303064666565646430306466656564643030646665656464303064666565646430306466656564643030646665656464303064666565646430306466656564",
			txHash: "ebbe667be5e4c55db2a29da7738efc3197bf1c80407323b086ab650124240c56",
			tx:     domain.Transaction{TxID: "01JBX7Q8ZJ5V6Q0E9Y3W2K4M1Q", Timestamp: 1767225600323456789, Collection: "users", DocID: "user_1", Op: domain.TxOpDelete, ParentHash: "d00dfeedd00dfeedd00dfeedd00dfeedd00dfeedd00dfeedd00dfeedd00dfeed"},
		},
		{
			name:   "merge",
			hex:    "0a1a30314a42583751385a4a35563651304539593357324b344d31521095e0ddb9a0ca9cc3181a0575736572732206757365725f32280432107b226e616d65223a224772616365227d",
			txHash: "385e294850410db8747d2715184243180bec08968993339302c4fc9586cf7708",
			tx:     domain.Transaction{TxID: "01JBX7Q8ZJ5V6Q0E9Y3W2K4M1R", Timestamp: 1767225600423456789, Collection: "users", DocID: "user_2", Op: domain.TxOpMerge, Snapshot: []byte(`{"name":"Grace"}`)},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			blob, err := hex.DecodeString(tc.hex)
			if err != nil {
				t.Fatalf("fixture: %v", err)
			}
			reader := &charReader{data: blob}
			service := NewService(t.TempDir(), reader, chain.Codecs{Decoder: txv3.Decoder{}, Hasher: hash.SHA256{}})

			got, err := service.InspectBlob(context.Background(), charObjectHash)
			if err != nil {
				t.Fatalf("InspectBlob: %v", err)
			}
			want := BlobResult{ObjectHash: charObjectHash, TxHash: tc.txHash, Tx: tc.tx}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("result\n got %+v\nwant %+v", got, want)
			}
		})
	}
}

// TestCharInspectBlobCallsItsPorts pins what the service hands to its ports:
// the caller's context and the trimmed object hash to the reader, which is
// bound to the repository of the service; the blob bytes, unchanged, to both
// the decoder and the hasher. The composition root wires the ports
// (internal/wire, Process.InspectService) and binds them and the service to
// the path the driver resolved; a port that got another object or other
// bytes would read the wrong object or print a wrong tx hash.
func TestCharInspectBlobCallsItsPorts(t *testing.T) {
	tx := domain.Transaction{TxID: "01HINSPECT", Timestamp: 7, Collection: "users", DocID: "doc", Op: domain.TxOpPut, Snapshot: []byte(`{}`)}
	reader := &charReader{data: []byte("blob bytes")}
	decoder := &charDecoder{tx: tx}
	hasher := &charHasher{sum: "sum-of-blob"}
	ctx := context.WithValue(context.Background(), charContextKey{}, "caller")

	// The absolute path a driver makes of a relative --repo: nothing is read
	// from disk, the reader is a fake.
	repoPath, err := filepath.Abs("some/repo")
	if err != nil {
		t.Fatalf("Abs: %v", err)
	}
	got, err := NewService(repoPath, reader, chain.Codecs{Decoder: decoder, Hasher: hasher}).InspectBlob(ctx, "\t"+charObjectHash+" \n")
	if err != nil {
		t.Fatalf("InspectBlob: %v", err)
	}
	if want := (BlobResult{ObjectHash: charObjectHash, TxHash: "sum-of-blob", Tx: tx}); !reflect.DeepEqual(got, want) {
		t.Fatalf("result %+v, want %+v", got, want)
	}
	if reader.calls != 1 || reader.hash != charObjectHash {
		t.Fatalf("reader got %d call(s), hash %q; want 1, %q", reader.calls, reader.hash, charObjectHash)
	}
	if reader.ctx.Value(charContextKey{}) != "caller" {
		t.Fatal("the reader must receive the caller's context")
	}
	if decoder.calls != 1 || string(decoder.data) != "blob bytes" || hasher.calls != 1 || string(hasher.data) != "blob bytes" {
		t.Fatalf("decoder: %d call(s) with %q; hasher: %d call(s) with %q", decoder.calls, decoder.data, hasher.calls, hasher.data)
	}
}

// TestCharInspectBlobValidatesTheObjectHash pins which hashes are accepted:
// exactly 40 hexadecimal digits after trimming white space, in either case
// and returned as typed (not lowercased). Abbreviated hashes, SHA-256 object
// ids (64 digits) and anything that is not hexadecimal are ErrInvalidHash; a
// blank value is ErrHashRequired. The CLI turns both into a usage error
// without opening the repository.
func TestCharInspectBlobValidatesTheObjectHash(t *testing.T) {
	upper := strings.ToUpper(charObjectHash)
	cases := []struct {
		name  string
		input string
		want  string // the hash the reader must get; "" when rejected
		err   error
	}{
		{"lower case", charObjectHash, charObjectHash, nil},
		{"upper case is kept", upper, upper, nil},
		{"surrounding white space", " \t" + charObjectHash + "\r\n", charObjectHash, nil},
		{"all zeros", strings.Repeat("0", 40), strings.Repeat("0", 40), nil},
		{"empty", "", "", ErrHashRequired},
		{"blank", " \t\n", "", ErrHashRequired},
		{"abbreviated", charObjectHash[:7], "", ErrInvalidHash},
		{"39 digits", charObjectHash[:39], "", ErrInvalidHash},
		{"41 digits", charObjectHash + "0", "", ErrInvalidHash},
		{"sha256 object id", strings.Repeat("ab", 32), "", ErrInvalidHash},
		{"not hexadecimal", "g" + charObjectHash[1:], "", ErrInvalidHash},
		{"inner space", charObjectHash[:20] + " " + charObjectHash[21:], "", ErrInvalidHash},
		{"0x prefix", "0x" + charObjectHash[2:], "", ErrInvalidHash},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reader := &charReader{data: []byte("blob")}
			got, err := NewService(t.TempDir(), reader, chain.Codecs{Decoder: &charDecoder{}, Hasher: &charHasher{sum: "sum"}}).InspectBlob(context.Background(), tc.input)
			if err != tc.err {
				t.Fatalf("error %v, want %v", err, tc.err)
			}
			if tc.err != nil {
				if reader.calls != 0 || !reflect.DeepEqual(got, BlobResult{}) {
					t.Fatalf("a rejected hash reached the reader (%d call(s)) or returned %+v", reader.calls, got)
				}
				return
			}
			if got.ObjectHash != tc.want || reader.hash != tc.want {
				t.Fatalf("object hash %q (reader got %q), want %q", got.ObjectHash, reader.hash, tc.want)
			}
		})
	}
}

// TestCharInspectBlobChecksInOrder pins the order of the checks: the hash is
// validated before the repository path the service is bound to (a driver
// binds a blank path as it is), and the path before anything is read. With
// several mistakes at once the caller sees the same error as today.
func TestCharInspectBlobChecksInOrder(t *testing.T) {
	cases := []struct {
		name, repo, hash string
		want             error
	}{
		{"no hash, no repository", "", "", ErrHashRequired},
		{"bad hash, no repository", " ", "nope", ErrInvalidHash},
		{"good hash, no repository", " \t", charObjectHash, domain.ErrRepoPathRequired},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reader := &charReader{}
			got, err := NewService(tc.repo, reader, chain.Codecs{Decoder: &charDecoder{}, Hasher: &charHasher{}}).InspectBlob(context.Background(), tc.hash)
			if err != tc.want {
				t.Fatalf("error %v, want %v", err, tc.want)
			}
			if reader.calls != 0 || !reflect.DeepEqual(got, BlobResult{}) {
				t.Fatalf("reader calls %d, result %+v", reader.calls, got)
			}
		})
	}
}

// TestCharInspectBlobPortErrors pins what the caller gets when a port fails:
// the reader's error unchanged (so ErrBlobNotFound and git errors keep their
// identity and text), and a decoder error behind the prefix "decode tx: "
// with the cause still matched by errors.Is. In both cases the result is the
// zero value and the later ports are not called.
func TestCharInspectBlobPortErrors(t *testing.T) {
	t.Run("reader", func(t *testing.T) {
		for _, readErr := range []error{ErrBlobNotFound, errors.New("open repository: boom")} {
			reader := &charReader{err: readErr}
			decoder, hasher := &charDecoder{}, &charHasher{}
			got, err := NewService(t.TempDir(), reader, chain.Codecs{Decoder: decoder, Hasher: hasher}).InspectBlob(context.Background(), charObjectHash)
			if err != readErr {
				t.Fatalf("error %v, want the reader's error %v", err, readErr)
			}
			if decoder.calls != 0 || hasher.calls != 0 || !reflect.DeepEqual(got, BlobResult{}) {
				t.Fatalf("decoder calls %d, hasher calls %d, result %+v", decoder.calls, hasher.calls, got)
			}
		}
	})

	t.Run("decoder", func(t *testing.T) {
		cause := errors.New("not a transaction")
		decoder, hasher := &charDecoder{err: cause}, &charHasher{}
		got, err := NewService(t.TempDir(), &charReader{data: []byte("blob")}, chain.Codecs{Decoder: decoder, Hasher: hasher}).InspectBlob(context.Background(), charObjectHash)
		if err == nil || err.Error() != "decode tx: not a transaction" || !errors.Is(err, cause) {
			t.Fatalf("error %q, want %q wrapping the cause", err, "decode tx: not a transaction")
		}
		if hasher.calls != 0 || !reflect.DeepEqual(got, BlobResult{}) {
			t.Fatalf("hasher calls %d, result %+v", hasher.calls, got)
		}
	})

	t.Run("a blob that is not TxV3", func(t *testing.T) {
		garbage := []byte{0xff, 0xff, 0xff}
		_, cause := txv3.Decode(garbage)
		if cause == nil {
			t.Fatal("the fixture must not decode")
		}
		_, err := NewService(t.TempDir(), &charReader{data: garbage}, chain.Codecs{Decoder: txv3.Decoder{}, Hasher: hash.SHA256{}}).InspectBlob(context.Background(), charObjectHash)
		// protobuf-go varies the spelling of its own messages on purpose, so
		// the expected text is built from the decoder's error of this run.
		if want := "decode tx: " + cause.Error(); err == nil || err.Error() != want {
			t.Fatalf("error %q, want %q", err, want)
		}
		if !strings.HasPrefix(err.Error(), "decode tx: decode txv3: ") {
			t.Fatalf("error %q must name both layers", err)
		}
	})
}

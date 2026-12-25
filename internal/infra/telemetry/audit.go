package telemetry

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"time"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
)

// auditActor is the actor of every audit record: the log only ever records
// what the watch command applied.
const auditActor = "index-watch"

// AuditRecord is the JSON Lines envelope emitted for every applied tx when
// --audit-log is set. Records are emitted only after the SQLite transaction
// that applied the tx committed, so the log never lists rolled-back work.
// Fields are kept short to keep the file compact.
//
// Invariants: the keys, their order and the form of "ts" are what consumers
// parse; the characterization tests pin a record byte for byte.
type AuditRecord struct {
	Timestamp  string `json:"ts"` // RFC 3339 in UTC, up to nine fractional digits, no trailing zeros
	TxID       string `json:"tx_id"`
	Collection string `json:"collection"`
	DocID      string `json:"doc_id"`
	Op         string `json:"op"`
	Actor      string `json:"actor"` // always auditActor
}

// AuditLogger writes one audit record per applied tx (OnTxApplied, its part
// of indexapp.Observer) to a buffered writer. The records reach the
// destination on Flush, on Close, whenever the 4096-byte buffer fills, and
// on every tick of the flusher Start launches. The other observer callbacks
// write nothing, so the logger composes with Metrics through
// indexapp.NewCombinedObserver.
//
// Concurrency: safe for concurrent use. mu guards the buffered writer, so
// the sync loop, the flusher and any caller of Flush or Close may run at
// once and every record still reaches the destination whole and once (the
// characterization tests pin it under the race detector). The logger owns
// the flusher: it ends with the context given to Start or with Close, and
// Close waits for it.
type AuditLogger struct {
	mu        sync.Mutex       // guards writer
	writer    *bufio.Writer    // records not yet flushed, in front of the destination
	closer    io.Closer        // the file to close; nil for "-", a stream the logger does not own
	stop      chan struct{}    // closed once by Close (stopOnce) to end the flusher
	done      chan struct{}    // closed by the flusher as it ends
	started   atomic.Bool      // set by Start; Close waits for done only then
	startOnce sync.Once        // Start launches the flusher once
	stopOnce  sync.Once        // Close closes stop once
	clock     func() time.Time // source of "ts": time.Now, or a fake clock in tests
}

// AuditOptions controls AuditLogger behavior.
type AuditOptions struct {
	// Path is the output destination. "-" means Stdout; any other value is
	// opened with O_APPEND|O_CREATE|O_WRONLY mode 0o644.
	Path string
	// Stdout receives the records when Path is "-". Commands pass their own
	// output stream so in-process execution never writes to os.Stdout
	// directly; nil falls back to os.Stdout.
	Stdout io.Writer
	// FlushInterval is accepted and ignored: the flusher runs at the
	// interval given to Start (one second when that is zero), and a logger
	// that is never started flushes only on Flush, Close and a full buffer.
	// No caller of this module sets it; it stays because the type is
	// exported and a characterization test pins that the field is not read.
	FlushInterval time.Duration
}

// NewAuditLogger opens the destination opts names and returns a logger
// whose flusher does not run yet: the caller calls Start to launch it and
// Close to flush and release the destination.
//
// Guarantees: a file is appended to, never truncated, and created with mode
// 0644 (less the umask) when missing, so it exists from this call on; its
// directory is not created. The stream of "-", opts.Stdout or else
// os.Stdout as it is at this call, is never closed by the logger.
// Errors: "audit log path is empty" for an empty Path (Stdout does not make
// it valid); "open audit log \"<path>\": <cause>" with the error of
// os.OpenFile wrapped.
// Concurrency: safe from any goroutine.
//
// Time: O(1) | Space: O(1), the 4096-byte buffer.
func NewAuditLogger(opts AuditOptions) (*AuditLogger, error) {
	var writer io.Writer
	var closer io.Closer
	switch opts.Path {
	case "":
		return nil, fmt.Errorf("audit log path is empty")
	case "-":
		writer = opts.Stdout
		if writer == nil {
			writer = os.Stdout
		}
	default:
		file, err := os.OpenFile(opts.Path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
		if err != nil {
			return nil, fmt.Errorf("open audit log %q: %w", opts.Path, err)
		}
		writer = file
		closer = file
	}
	return &AuditLogger{
		writer: bufio.NewWriter(writer),
		closer: closer,
		stop:   make(chan struct{}),
		done:   make(chan struct{}),
		clock:  time.Now,
	}, nil
}

// Start launches the flusher, the goroutine that flushes the buffer every
// flushInterval (one second when it is not positive), and returns at once.
// Only the first call counts: a later one, whatever its interval, does
// nothing.
//
// Requires: ctx is the watch command's context, so that the flusher ends
// when the command does.
// Guarantees: the flusher ends when ctx ends or Close is called, whichever
// comes first, and closes done as it ends. The error of a flush on a tick
// is dropped there; the buffer keeps it, so the next Flush or Close returns
// it.
// Concurrency: safe from any goroutine; startOnce makes the launch happen
// once.
// Why the default: time.NewTicker panics on an interval that is not
// positive, and `--audit-flush-interval 0` passes zero.
//
// Time: O(1), and O(b) per tick | Space: O(1), where b is the number of
// buffered bytes a tick flushes.
func (a *AuditLogger) Start(ctx context.Context, flushInterval time.Duration) {
	a.startOnce.Do(func() {
		a.started.Store(true)
		if flushInterval <= 0 {
			flushInterval = time.Second
		}
		go func() {
			defer close(a.done)
			ticker := time.NewTicker(flushInterval)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-a.stop:
					return
				case <-ticker.C:
					_ = a.Flush()
				}
			}
		}()
	})
}

// OnTxApplied appends the record of event to the buffer as one JSON line:
// the clock's time in UTC, the event's fields and the fixed actor. The line
// reaches the destination on the next flush, not during this call unless
// the buffer fills.
//
// Guarantees: empty fields are written, not omitted; "<", ">", "&", U+2028
// and U+2029 come out escaped (encoding/json). A write error is not
// reported here: the buffer keeps it, and Flush and Close return it.
// Concurrency: safe from any goroutine; the record is encoded outside the
// lock and written under mu in one piece.
//
// Time: O(r) | Space: O(r), where r is the size of the record.
func (a *AuditLogger) OnTxApplied(event indexapp.TxEvent) {
	record := AuditRecord{
		Timestamp:  a.clock().UTC().Format(time.RFC3339Nano),
		TxID:       event.TxID,
		Collection: event.Collection,
		DocID:      event.DocID,
		Op:         event.Op,
		Actor:      auditActor,
	}
	encoded, _ := json.Marshal(record) // every field is a string: Marshal cannot fail
	a.mu.Lock()
	defer a.mu.Unlock()
	_, _ = a.writer.Write(encoded)
	_ = a.writer.WriteByte('\n')
}

// OnSyncError satisfies indexapp.Observer and writes nothing. Sync-level
// errors are surfaced via metrics and on stderr (index watch prints each
// failed pass); they are deliberately kept out of the audit log so the file
// stays a faithful record of applied txs only.
func (a *AuditLogger) OnSyncError(string, string) {}

// OnSyncDuration satisfies indexapp.Observer and writes nothing, for the
// reason OnSyncError gives.
func (a *AuditLogger) OnSyncDuration(float64) {}

// OnSyncSuccess satisfies indexapp.Observer and writes nothing, for the
// reason OnSyncError gives.
func (a *AuditLogger) OnSyncSuccess(indexapp.SyncResult) {}

// Flush writes the buffered records to the destination.
//
// Errors: the destination's error as it is, on this and every later call:
// the buffer keeps the first write error.
// Concurrency: safe from any goroutine; it holds mu while it writes.
//
// Time: O(b) | Space: O(1), where b is the number of buffered bytes (at
// most 4096).
func (a *AuditLogger) Flush() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.writer.Flush()
}

// Close stops the flusher and waits for it to end, flushes the buffer, and
// closes the destination when it is a file.
//
// Guarantees: every record written before the call reaches the destination
// unless the destination fails; the stream of "-" is never closed. Close
// never panics, and never blocks on a flusher that already ended with its
// context, however often it is called.
// Errors: the destination's error as it is when the flush fails, else the
// error of closing the file. A second Close of a file therefore returns
// "close <path>: file already closed" (os.ErrClosed): repeating Close is
// safe, but not silent, and the characterization tests pin that. For "-",
// every call returns nil after a clean flush.
// Concurrency: safe from any goroutine; stopOnce closes stop once.
//
// Time: O(b) | Space: O(1), where b is the number of buffered bytes.
func (a *AuditLogger) Close() error {
	a.stopOnce.Do(func() { close(a.stop) })
	if a.started.Load() {
		<-a.done
	}
	if err := a.Flush(); err != nil {
		return err
	}
	if a.closer != nil {
		return a.closer.Close()
	}
	return nil
}

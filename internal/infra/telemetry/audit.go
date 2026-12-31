package telemetry

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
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
// that applied the tx committed, so the log never lists rolled-back work;
// it may lack applied work, since a record is written once and after the
// commit (see AuditLogger for what a crash loses). Fields are kept short to
// keep the file compact.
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
// Invariants: a write that fails loses the records the buffer held, and
// only those: the buffer starts again empty, the error goes to whoever asked
// for the write (see AuditOptions.OnError), and the records that follow are
// written. When the destination was left inside a record, the next batch
// starts with a newline, so every record after a failure is a line of its
// own.
// What a crash loses: the log is written at most once and never ahead of
// the sidecar. A record exists only in the buffer from the commit of its
// transaction until the next flush, so a process that ends without Close
// (a crash, a kill) loses the records of the transactions committed since
// the last flush: at most one flush interval of them, one second by
// default, or 4096 bytes, whichever comes first. Those transactions stay
// applied, and no later sync writes their records, because the sidecar
// already holds them. What was flushed is in the hands of the operating
// system, not on the device: neither a flush nor Close asks for the file to
// be synced, so a crash of the machine, or a power loss, can also take
// records that were flushed but not yet written back, with whatever a
// truncated last line leaves. A reader that needs every applied transaction
// reads the sidecar or the ledger; the log tells what a watch applied while
// it ran, as far as it got to say it.
// Concurrency: safe for concurrent use. mu guards the buffered writer and the
// destination, so the sync loop, the flusher and any caller of Flush or
// Close may run at once and every record still reaches the destination whole
// and once (the characterization tests pin it under the race detector). The
// logger owns the flusher: it ends with the context given to Start or with
// Close, and Close waits for it.
type AuditLogger struct {
	mu        sync.Mutex       // guards writer and dest
	writer    *bufio.Writer    // records not yet flushed, in front of dest
	dest      *destination     // the file or stream, behind writer
	closer    io.Closer        // the file to close; nil for "-", a stream the logger does not own
	onError   func(error)      // AuditOptions.OnError; may be nil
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
	// No production code sets it; only one test does,
	// TestCharAuditFlushIntervalComesOnlyFromStart, which pins that the
	// field is not read.
	FlushInterval time.Duration
	// OnError, when not nil, receives the errors of writing the log that no
	// caller receives otherwise: those of the flusher's ticks and those of
	// a full buffer spilling while OnTxApplied writes a record. Flush and
	// Close return their own errors instead. Nil drops those errors; the
	// records that follow are written either way.
	//
	// It is called without the logger's lock, from the sync loop or the
	// flusher, possibly both at once, so it must be safe for concurrent use;
	// it must not call Close, which waits for the flusher.
	OnError func(error)
}

// NewAuditLogger opens the destination opts names and returns a logger
// whose flusher does not run yet: the caller calls Start to launch it and
// Close to flush and release the destination.
//
// Guarantees: a file is appended to, never truncated, and created with mode
// 0644 (less the umask) when missing, so it exists from this call on; its
// directory is not created. The stream of "-", opts.Stdout or else
// os.Stdout as it is at this call, is never closed by the logger.
// Errors: a plain error, which matches no sentinel, for an empty Path
// (Stdout does not make it valid); the error of os.OpenFile, wrapped, behind
// the step and the path.
// Concurrency: safe from any goroutine.
//
// Time: O(1) | Space: O(1): one open system call for a file, and the
// 4096-byte buffer.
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
	dest := &destination{w: writer}
	return &AuditLogger{
		writer:  bufio.NewWriter(dest),
		dest:    dest,
		closer:  closer,
		onError: opts.OnError,
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
		clock:   time.Now,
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
// goes to AuditOptions.OnError, and the records written after it are
// flushed on the next tick.
// Concurrency: safe from any goroutine; startOnce makes the launch happen
// once.
// Why the default: time.NewTicker panics on an interval that is not
// positive, and `--audit-flush-interval 0` passes zero.
//
// Time: O(1) | Space: O(1) to launch. The flusher: O(b) | O(1) per tick,
// where b is the number of buffered bytes the tick flushes (see Flush).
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
					if err := a.Flush(); err != nil && a.onError != nil {
						a.onError(err)
					}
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
// and U+2029 come out escaped (encoding/json). When the buffer fills and
// the destination fails, the buffered records and this one are lost, the
// error goes to AuditOptions.OnError, and the next record starts a new
// buffer (see AuditLogger).
// Concurrency: safe from any goroutine; the record is encoded outside the
// lock and written under mu in one piece; OnError is called after mu is
// released.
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
	_, err := a.writer.Write(encoded)
	if err == nil {
		err = a.writer.WriteByte('\n')
	}
	if err != nil {
		a.drop()
	}
	a.mu.Unlock()
	if err != nil && a.onError != nil {
		a.onError(err)
	}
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
// Errors: the destination's error as it is. The records it failed to write
// are lost, and a later Flush writes only what was recorded after it.
// Concurrency: safe from any goroutine; it holds mu while it writes.
//
// Time: O(b) | Space: O(1), where b is the number of buffered bytes (at
// most 4096).
func (a *AuditLogger) Flush() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	err := a.writer.Flush()
	if err != nil {
		a.drop()
	}
	return err
}

// drop recovers from a failed write to the destination: it discards what
// the buffer still holds, which the failure lost, and clears the buffer's
// error, so the records that follow are written. When the destination was
// left inside a record (a write that stopped part way, or a spill that cut
// a record before the failure), it puts a newline first in the new buffer,
// which ends the cut record's line.
//
// Requires: mu held.
// Why not keep the error, as bufio.Writer does: every later record would be
// dropped, silently, for the rest of the watch.
func (a *AuditLogger) drop() {
	a.writer.Reset(a.dest)
	if a.dest.midline {
		_ = a.writer.WriteByte('\n') // into the empty buffer: it cannot fail
	}
}

// Close stops the flusher and waits for it to end, flushes the buffer, and
// closes the destination when it is a file, whether the flush failed or
// not.
//
// Guarantees: every record written before the call reaches the destination
// unless the destination fails; a file is closed on every path; the stream
// of "-" is never closed. Close never panics, and never blocks on a flusher
// that already ended with its context, however often it is called. The file
// is closed, not synced: its last records are then the operating system's
// to write back (see AuditLogger).
// Errors: for a file, the errors of the flush and of the close joined
// (errors.Join), so errors.Is matches each and a single one reads as
// itself; a second Close of a file therefore returns "close <path>: file
// already closed" (os.ErrClosed): repeating Close is safe, but not silent,
// and the characterization tests pin that. For "-", the flush's error as it
// is, nil once nothing is left to write.
// Concurrency: safe from any goroutine; stopOnce closes stop once.
//
// Time: O(b) | Space: O(1), where b is the number of buffered bytes.
func (a *AuditLogger) Close() error {
	a.stopOnce.Do(func() { close(a.stop) })
	if a.started.Load() {
		<-a.done
	}
	err := a.Flush()
	if a.closer != nil {
		err = errors.Join(err, a.closer.Close())
	}
	return err
}

// destination is the writer behind the buffer: the file or stream of the
// log, and whether the bytes that reached it so far end inside a record.
//
// Why it tracks that: the buffer spills in blocks of 4096 bytes, so between
// flushes the destination may end inside a record; when a write then fails,
// the rest of that record is lost with the buffer, and the next batch must
// start on a line of its own (AuditLogger.drop).
// Concurrency: guarded by AuditLogger.mu, as the buffer that writes to it.
type destination struct {
	w       io.Writer // the file or stream
	midline bool      // the last byte that reached w is not a newline
}

// Write writes p to the file or stream, and records whether the bytes w
// accepted end a line.
//
// Errors: w's, as they are.
//
// Time: O(len(p)) | Space: O(1).
func (d *destination) Write(p []byte) (int, error) {
	n, err := d.w.Write(p)
	if n > 0 {
		d.midline = p[n-1] != '\n'
	}
	return n, err
}

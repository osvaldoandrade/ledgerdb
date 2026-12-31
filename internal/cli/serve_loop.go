package cli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/spf13/cobra"
)

// requestLine is one line of the input of serve, as the goroutine that
// reads it hands it to the request loop: its bytes with the newline, or
// oversized for a line longer than the limit, whose bytes were dropped.
type requestLine struct {
	data      []byte
	oversized bool
}

// serveStdio runs the protocol on the streams of cmd. When its input is the
// standard input of the process, SIGINT and SIGTERM end the loop after the
// request in flight.
//
// Guarantees: serve itself writes nothing but protocol lines to the stdout
// of cmd: every request runs on streams of its own, and no command writes
// to the standard output of the process behind them
// (TestServeCommandsWriteOnlyToTheirStreams). A request that names the
// standard output of the process as a file to write, by one of the names of
// protocolStreams, is refused before it runs (handleLine), like one that
// names its standard input; by any other path it is not (streamOfProtocol).
// The signal handling is restored when it returns.
// Errors: those of run.
// Concurrency: see newServeCmd.
// Why the process streams are left alone: every invocation carries its
// streams, so a request cannot reach the protocol stream, and swapping
// os.Stdout and os.Stdin for the time of the loop would change them for the
// whole process, whatever else runs in it.
//
// Time: see run.
func (s *server) serveStdio(cmd *cobra.Command) error {
	in := cmd.InOrStdin()
	var stop <-chan os.Signal
	if in == io.Reader(os.Stdin) {
		signals := make(chan os.Signal, 1)
		signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
		defer signal.Stop(signals)
		stop = signals
	}
	return s.run(cmd.Context(), in, cmd.OutOrStdout(), stop)
}

// run answers the requests of in on out, one response line per request, in
// order, and runs idle maintenance whenever no request arrived for s.idle,
// until the end of in (nil), a stop signal or a cancelled ctx (nil), or an
// error.
//
// Guarantees: once it is told to stop, by stop or by ctx, it answers the
// request in flight and no other, however many lines wait in the input: it
// looks for the stop before it takes a line. Before, a stop and a line that
// were both ready were taken at random, and a client that sent its requests
// ahead of the answers had more of them run after the stop. The sidecar of
// --index-db is closed when it returns (closeIndex).
// Errors: the failure of in or of out, wrapped; the error names the failed
// step.
// Concurrency: run owns the goroutine that reads in (readRequestLines). At
// the end of in it awaits its end; when it returns for another reason it
// ends it first where the read can be interrupted (stopReader).
//
// Time: O(r + i) | Space: O(l), plus the requests and the idle maintenance
// (maybeMaintain), where r is the number of requests, i the number of idle
// periods and l the size of the longest line.
func (s *server) run(ctx context.Context, in io.Reader, out io.Writer, stop <-chan os.Signal) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer s.closeIndex()

	lines := make(chan requestLine)
	readErr := make(chan error, 1)
	go readRequestLines(ctx, in, s.maxLine, lines, readErr)

	encoder := json.NewEncoder(out)
	encoder.SetEscapeHTML(false)
	idle := time.NewTimer(s.idle)
	defer idle.Stop()

	for {
		// The stop first, without waiting: a select takes any of the cases
		// that are ready, and a line is ready whenever the client is ahead.
		select {
		case <-stop:
		case <-ctx.Done():
		default:
			select {
			case line, ok := <-lines:
				if !ok {
					return <-readErr
				}
				if err := encoder.Encode(s.handleLine(ctx, line)); err != nil {
					stopReader(cancel, in, lines)
					return fmt.Errorf("write response: %w", err)
				}
				idle.Reset(s.idle)
				continue
			case <-idle.C:
				s.maybeMaintain(ctx)
				idle.Reset(s.idle)
				continue
			case <-stop:
			case <-ctx.Done():
			}
		}
		stopReader(cancel, in, lines)
		return nil
	}
}

// stopReader ends the goroutine that reads in for run (readRequestLines)
// and waits for it, when its read can be interrupted: cancel tells it to
// stop, and a read deadline in the past wakes the read it may be blocked in.
// The deadline is lifted again once the goroutine has ended.
//
// Requires: lines is the channel readRequestLines sends on, which it closes
// when it ends, and cancel ends the context it watches.
// Guarantees: when it returns after an interruption, nothing reads in any
// more, and what in still holds is unread.
// Why it does not always wait: only a stream the runtime polls takes a
// deadline: a pipe or a socket this process opened, and a standard input
// its parent left in non-blocking mode. A standard input inherited in
// blocking mode (the usual one on Linux and macOS: a pipe, a terminal, a
// socket), and on Windows every pipe and every console, takes none: a read
// that blocks in the kernel cannot be interrupted, and serve must not wait
// for input to exit. The goroutine then ends at its next line, at the end
// of in, or with the process, which is where serve returns to but in a
// REPL, whose next line it takes.
// Why the read is not made interruptible there: on Unix it would have to
// wait for its input with poll(2) before every read, next to a pipe that
// wakes it, which is one more system call for every request serve answers;
// that is refused on a path as hot as this one.
//
// Time: O(1) | Space: O(1), plus the wait for the goroutine to end.
func stopReader(cancel context.CancelFunc, in io.Reader, lines <-chan requestLine) {
	cancel()
	stream, ok := in.(interface{ SetReadDeadline(time.Time) error })
	if !ok || stream.SetReadDeadline(time.Now()) != nil {
		return
	}
	for range lines {
		// A line read before the deadline; the loop that would answer it
		// has stopped.
	}
	_ = stream.SetReadDeadline(time.Time{})
}

// readRequestLines sends every line of in that is not blank on lines, with
// its newline, and a line longer than limit as oversized, without its
// bytes; then it sends on done how the input ended: nil at its end or when
// ctx was cancelled, else the read error. It closes lines when it returns.
//
// Requires: done has room for one value, so the final send never blocks.
// Concurrency: the goroutine of run; it ends at the end of in, at a read
// error (the deadline of stopReader among them), or at the first line after
// ctx was cancelled.
//
// Time: O(n) | Space: O(l), where n is the size of in and l that of its
// longest line, at most limit.
func readRequestLines(ctx context.Context, in io.Reader, limit int, lines chan<- requestLine, done chan<- error) {
	defer close(lines)
	reader := bufio.NewReaderSize(in, 64<<10)
	for {
		line, err := readRequestLine(reader, limit)
		if line.oversized || len(bytes.TrimSpace(line.data)) > 0 {
			select {
			case lines <- line:
			case <-ctx.Done():
				done <- nil
				return
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) || ctx.Err() != nil {
				err = nil
			} else {
				err = fmt.Errorf("read request: %w", err)
			}
			done <- err
			return
		}
	}
}

// readRequestLine reads the next line of r, up to and with its newline. A
// line longer than limit bytes is read to its end and dropped: it comes
// back as oversized, without data.
//
// Guarantees: a line that fits the buffer of r costs one allocation of its
// size, as bufio.Reader.ReadBytes does, and a longer one those of append as
// it grows; the bytes are the caller's.
// Errors: those of r, with what was read before them: io.EOF with the last
// line when it has no newline.
//
// Time: O(l) | Space: O(min(l, limit)), where l is the length of the line.
func readRequestLine(r *bufio.Reader, limit int) (requestLine, error) {
	var line requestLine
	for {
		chunk, err := r.ReadSlice('\n')
		switch {
		case line.oversized:
		case len(chunk) > limit-len(line.data):
			line = requestLine{oversized: true}
		default:
			line.data = append(line.data, chunk...)
		}
		if !errors.Is(err, bufio.ErrBufferFull) {
			return line, err
		}
	}
}

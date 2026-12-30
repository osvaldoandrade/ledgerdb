package cli

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// Tests of how the loop of serve ends, on fake families: at the end of its
// input, on a stop signal and with its context while a request runs or
// while it waits on a read it cannot interrupt, and when it can no longer
// write a response or read a request. TestServeEndsItsReaderWhenItStops
// (serve_usecases_test.go) covers the stop on a read it can interrupt. None
// of them sleeps: each waits on a channel the loop, a fake or a stream
// feeds, for a bounded time (testutil.Receive).

// shutdownOut is the stdout of a serve loop a test watches: it keeps what
// the loop wrote and tells the test of every write.
//
// Concurrency: the loop writes from its goroutine while the test reads;
// mu guards the text, and wrote has room for every response of a test.
type shutdownOut struct {
	mu    sync.Mutex
	text  strings.Builder
	wrote chan struct{} // one value per write: json.Encoder writes a response in one
}

// newShutdownOut returns an empty stream.
func newShutdownOut() *shutdownOut {
	return &shutdownOut{wrote: make(chan struct{}, 16)}
}

// Write appends p and tells the test.
func (o *shutdownOut) Write(p []byte) (int, error) {
	o.mu.Lock()
	o.text.Write(p)
	o.mu.Unlock()
	o.wrote <- struct{}{}
	return len(p), nil
}

// String returns what the loop wrote so far.
func (o *shutdownOut) String() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.text.String()
}

// heldDocs is a Documents whose get stays in flight for as long as the test
// wants: it tells the test on started that the request reached the use
// case, and answers once release is closed. It is not passedDocs because
// that one answers at once, and a test of a stop during a request needs the
// request to be running when the stop arrives.
//
// Invariants: the embedded Documents is nil, so any other doc command
// panics.
type heldDocs struct {
	Documents // nil: only GetService is called

	started chan struct{} // one value per get that began
	release chan struct{} // closed by the test: every get then answers
}

// GetService returns d as the use case of `doc get`.
func (d *heldDocs) GetService(Config) DocGetter { return d }

// Get reports that it began, waits for the release and returns an empty
// document.
func (d *heldDocs) Get(context.Context, string, string) (docapp.GetResult, error) {
	d.started <- struct{}{}
	<-d.release
	return docapp.GetResult{Payload: []byte(`{}`), Op: domain.TxOpPut}, nil
}

// shutdownServer returns a server on fake families that syncs no sidecar,
// as throughServer builds it.
func shutdownServer(t *testing.T) *server {
	t.Helper()
	now := time.Now()
	srv, _, _, _ := throughServer(t, &now)
	srv.indexDB = ""
	return srv
}

// shutdownGet is the request line of a `doc get` with the given id.
func shutdownGet(id string) string {
	return `{"id":` + id + `,"args":["doc","get","users","u1"]}`
}

// TestServeEndsAtTheEndOfItsInput checks the ordinary end of serve: when
// its input ends, every request read before the end has been answered, in
// order, the last one too although its line has no newline, and run
// returns nil, having waited for its reader. A client that closes the pipe
// right after its last request must still get its answer.
func TestServeEndsAtTheEndOfItsInput(t *testing.T) {
	srv := shutdownServer(t)
	reader, writer := io.Pipe()
	out := newShutdownOut()
	done := make(chan error, 1)
	go func() { done <- srv.run(context.Background(), reader, out, nil) }()

	// The write of the last line returns once the reader took it: the end of
	// the input then races with nothing but the answer.
	go func() {
		_, _ = io.WriteString(writer, shutdownGet("1")+"\n"+shutdownGet("2")+"\n\n"+shutdownGet("3"))
		_ = writer.Close()
	}()
	if err := testutil.Receive(t, "serve to end at the end of its input", done); err != nil {
		t.Fatalf("serve at the end of its input returned %v, want nil", err)
	}
	responses := passedResponses(t, out.String())
	if len(responses) != 3 {
		t.Fatalf("serve answered %d request(s) before the end of its input, want 3: %s", len(responses), out.String())
	}
	for i, response := range responses {
		if want := string(rune('1' + i)); response.ExitCode != 0 || string(response.ID) != want {
			t.Errorf("response %d: %+v; want request %s answered with exit 0", i+1, response, want)
		}
	}
}

// TestServeAnswersTheRequestInFlightBeforeItStops checks a stop that
// arrives while a request runs, as a signal or as the end of the context:
// the request is answered, with the exit code of its command, and only then
// does run return nil. A client that asked for a write must learn its
// outcome even when the process was told to stop meanwhile.
func TestServeAnswersTheRequestInFlightBeforeItStops(t *testing.T) {
	for _, how := range []string{"a signal", "its context"} {
		t.Run(how, func(t *testing.T) {
			srv := shutdownServer(t)
			held := &heldDocs{started: make(chan struct{}, 1), release: make(chan struct{})}
			srv.deps.Docs = held
			reader, writer := io.Pipe()
			defer func() { _ = writer.Close() }()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			stop := make(chan os.Signal, 1)
			out := newShutdownOut()
			done := make(chan error, 1)
			go func() { done <- srv.run(ctx, reader, out, stop) }()

			go func() { _, _ = io.WriteString(writer, shutdownGet("1")+"\n") }()
			testutil.Receive(t, "the request to reach its use case", held.started)
			if how == "a signal" {
				stop <- os.Interrupt
			} else {
				cancel()
			}
			close(held.release)

			if err := testutil.Receive(t, "serve to stop on "+how, done); err != nil {
				t.Fatalf("serve stopped by %s returned %v, want nil", how, err)
			}
			responses := passedResponses(t, out.String())
			if len(responses) != 1 || string(responses[0].ID) != "1" || responses[0].ExitCode != 0 {
				t.Fatalf("serve stopped by %s during a request wrote %s; want that request answered with exit 0", how, out.String())
			}
		})
	}
}

// TestServeStopsWithoutWaitingForAReadItCannotInterrupt checks the stop of
// serve on a stream whose read takes no deadline (an in-memory pipe here; an
// inherited standard input in a process): on a signal or with its context,
// run returns nil while its reader is still blocked in the read, without
// waiting for input that may never come, and answers nothing more. The
// reader ends at the end of the input, which the test then gives it.
func TestServeStopsWithoutWaitingForAReadItCannotInterrupt(t *testing.T) {
	for _, how := range []string{"a signal", "its context"} {
		t.Run(how, func(t *testing.T) {
			srv := shutdownServer(t)
			reader, writer := io.Pipe()
			defer func() { _ = writer.Close() }()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			stop := make(chan os.Signal, 1)
			out := newShutdownOut()
			done := make(chan error, 1)
			go func() { done <- srv.run(ctx, reader, out, stop) }()

			// One answered request proves the loop runs and the reader is
			// back in its read when the loop is told to stop.
			if _, err := io.WriteString(writer, shutdownGet("1")+"\n"); err != nil {
				t.Fatal(err)
			}
			testutil.Receive(t, "the answer to the first request", out.wrote)
			if how == "a signal" {
				stop <- os.Interrupt
			} else {
				cancel()
			}
			if err := testutil.Receive(t, "serve to stop on "+how+" with its reader blocked", done); err != nil {
				t.Fatalf("serve stopped by %s returned %v, want nil", how, err)
			}
			if responses := passedResponses(t, out.String()); len(responses) != 1 || string(responses[0].ID) != "1" {
				t.Fatalf("serve stopped by %s wrote %s; want the one answer it gave before", how, out.String())
			}
		})
	}
}

// errShutdownStream is the error of the streams these tests break.
// Read-only.
var errShutdownStream = errors.New("the stream is broken")

// TestServeReportsAResponseItCannotWrite checks the end of serve when its
// output fails: run returns "write response: " with the cause, which
// errors.Is still matches, after the request whose answer was lost ran, and
// on a stream whose read can be interrupted its reader has ended: a line
// written afterwards is still in the pipe. A client that went away must end
// the process with an error, not leave it answering nobody.
func TestServeReportsAResponseItCannotWrite(t *testing.T) {
	srv := shutdownServer(t)
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = reader.Close()
		_ = writer.Close()
	}()
	if reader.SetReadDeadline(time.Time{}) != nil {
		t.Skip("a pipe takes no read deadline on this platform")
	}
	done := make(chan error, 1)
	go func() {
		done <- srv.run(context.Background(), reader, writerFunc(func([]byte) (int, error) { return 0, errShutdownStream }), nil)
	}()
	if _, err := writer.WriteString(shutdownGet("1") + "\n"); err != nil {
		t.Fatal(err)
	}
	err = testutil.Receive(t, "serve to end on an output it cannot write", done)
	if !errors.Is(err, errShutdownStream) || err.Error() != "write response: "+errShutdownStream.Error() {
		t.Fatalf("serve whose output failed returned %v; want \"write response: \" with the cause", err)
	}

	// Nothing reads the pipe any more: the next line stays in it.
	line := shutdownGet("2") + "\n"
	if _, err := writer.WriteString(line); err != nil {
		t.Fatal(err)
	}
	if err := reader.SetReadDeadline(time.Now().Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(line))
	if _, err := io.ReadFull(reader, got); err != nil || string(got) != line {
		t.Fatalf("the line written after serve ended: %q, %v; want it unread in the pipe", got, err)
	}
}

// writerFunc is a function as an io.Writer.
type writerFunc func(p []byte) (int, error)

// Write calls f.
func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

// TestServeReportsAnInputItCannotRead checks the end of serve when its
// input fails with anything but its end: the requests read before the
// failure are answered, and run returns "read request: " with the cause,
// which errors.Is still matches. The failure of a pipe must not look like
// the client's orderly end.
func TestServeReportsAnInputItCannotRead(t *testing.T) {
	srv := shutdownServer(t)
	in := io.MultiReader(strings.NewReader(shutdownGet("1")+"\n"), readerFunc(func([]byte) (int, error) { return 0, errShutdownStream }))
	out := newShutdownOut()
	err := srv.run(context.Background(), in, out, nil)
	if !errors.Is(err, errShutdownStream) || err.Error() != "read request: "+errShutdownStream.Error() {
		t.Fatalf("serve whose input failed returned %v; want \"read request: \" with the cause", err)
	}
	if responses := passedResponses(t, out.String()); len(responses) != 1 || string(responses[0].ID) != "1" || responses[0].ExitCode != 0 {
		t.Fatalf("serve whose input failed wrote %s; want the request before the failure answered", out.String())
	}
}

// readerFunc is a function as an io.Reader.
type readerFunc func(p []byte) (int, error)

// Read calls f.
func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

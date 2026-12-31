package cli

import (
	"testing"
	"time"
)

// Tests of what serve refuses before it runs a request (serve_protocol.go).

// TestServeRefusesARequestThatNamesAStandardStreamOfTheProcess checks the
// guard of the protocol streams: a request that names the standard output
// of the process as a file, by one of the names serve knows, is refused
// with a validation error before it runs, as one that names its standard
// input always was; a command given it would write between the responses.
// A name serve does not know is not refused.
func TestServeRefusesARequestThatNamesAStandardStreamOfTheProcess(t *testing.T) {
	now := time.Now()
	srv, docs, _, _ := throughServer(t, &now)
	srv.indexDB = ""
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"schema", "scaffold", "users", "--output", "/dev/stdout"}, "invalid request: /dev/stdout would write to the serve protocol stream; name a file"},
		{[]string{"backup", "-o=/dev/fd/1"}, "invalid request: /dev/fd/1 would write to the serve protocol stream; name a file"},
		{[]string{"backup", "--output=/proc/self/fd/1"}, "invalid request: /proc/self/fd/1 would write to the serve protocol stream; name a file"},
		{[]string{"backup", "--output", "CONOUT$"}, "invalid request: CONOUT$ would write to the serve protocol stream; name a file"},
		{[]string{"doc", "put", "users", "u1", "--file", "/dev/stdin"}, `invalid request: /dev/stdin would read the serve protocol stream; send the content in "stdin" or a file`},
		{[]string{"doc", "put", "users", "u1", "--file=CONIN$"}, `invalid request: CONIN$ would read the serve protocol stream; send the content in "stdin" or a file`},
	} {
		response := throughRequest(srv, tc.args...)
		if _, message := cliDecodeErrorForTest(t, response.Stderr); response.ExitCode != ExitInvalid || message != tc.want {
			t.Errorf("%q: exit %d, message %q; want a validation error %q", tc.args, response.ExitCode, message, tc.want)
		}
	}
	if len(docs.payloads) != 0 {
		t.Errorf("a refused request ran: %d put(s)", len(docs.payloads))
	}
	// A path serve has no name for runs: the guard compares names.
	if response := throughRequest(srv, "doc", "put", "users", "/dev/stdout/x", "--payload", "{}"); response.ExitCode != 0 || len(docs.payloads) != 1 {
		t.Errorf("a request with an argument that only contains a name: %+v; want it run", response)
	}
}

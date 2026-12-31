package cli

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"runtime/debug"
	"slices"
	"strings"
	"unicode/utf8"
)

// serveRequest is one request line of the protocol.
//
// Invariants: the name of the type is part of the protocol: encoding/json
// quotes it in the error of a request whose fields have the wrong type
// ("Go struct field serveRequest.args"), which a characterization test pins.
type serveRequest struct {
	ID   json.RawMessage `json:"id"`   // echoed as it is; null when missing
	Args []string        `json:"args"` // the arguments, without "ledgerdb"
	// Stdin is the standard input of the command, empty when nil: what
	// `doc put --file -` and `doc patch --file -` read.
	Stdin *string `json:"stdin,omitempty"`
}

// serveIndexSync is the "index_sync" of a response: whether the
// write-through brought the sidecar to main, the commit it reached, or the
// message of its error.
type serveIndexSync struct {
	OK         bool   `json:"ok"`
	LastCommit string `json:"last_commit,omitempty"`
	Error      string `json:"error,omitempty"`
}

// serveResponse is one response line of the protocol. The order of its
// fields is the order of the keys on the wire.
type serveResponse struct {
	ID             json.RawMessage `json:"id"`
	ExitCode       int             `json:"exit_code"`
	Stdout         string          `json:"stdout"`
	Stderr         string          `json:"stderr"`
	StdoutEncoding string          `json:"stdout_encoding,omitempty"` // serveStreamBase64, or "" for UTF-8
	StderrEncoding string          `json:"stderr_encoding,omitempty"` // serveStreamBase64, or "" for UTF-8
	IndexSync      *serveIndexSync `json:"index_sync,omitempty"`      // nil when the sidecar was not refreshed
}

// handleLine answers one request line: it parses and checks the request,
// then runs it (execute).
//
// Guarantees: a line longer than the limit, a line that is not a request, a
// request without "args", and a request that names the standard input or
// output of the process (streamOfProtocol) get a validation error (exit 2)
// with the id the line carried, if any (null for a line that was dropped or
// does not parse), and run nothing.
//
// Time: O(l) | Space: O(l), plus the request, where l is the size of line.
func (s *server) handleLine(ctx context.Context, line requestLine) serveResponse {
	if line.oversized {
		return rejectRequest(nil, fmt.Errorf("invalid request: line longer than %d bytes", s.maxLine))
	}
	var req serveRequest
	if err := json.Unmarshal(line.data, &req); err != nil {
		return rejectRequest(req.ID, fmt.Errorf("invalid request: %w", err))
	}
	if req.Args == nil {
		return rejectRequest(req.ID, errors.New(`invalid request: "args" must be an array of strings`))
	}
	if arg, harm, ok := streamOfProtocol(req.Args); ok {
		return rejectRequest(req.ID, fmt.Errorf("invalid request: %s would %s", arg, harm))
	}
	return s.execute(ctx, req)
}

// rejectRequest returns the response to a request that cannot run: exit 2
// and err on stderr as a JSON validation error, whatever the request asked.
//
// Time: O(m) | Space: O(m), where m is the length of err's text.
func rejectRequest(id json.RawMessage, err error) serveResponse {
	var stderr bytes.Buffer
	_ = writeCLIError(&stderr, validationError(err), true, nil)
	return serveResponse{ID: id, ExitCode: ExitInvalid, Stderr: stderr.String()}
}

// streamOfProtocol returns the first argument of args that names the
// standard input or output of the process (protocolStreams), as it is or as
// the value of a flag ("--file=/dev/stdin", "--output=/dev/stdout"), what a
// command given it would do to the protocol, and whether there is one.
//
// Guarantees: it compares names, so it refuses the spellings of the table
// and nothing else: a path that reaches one of the two streams another way
// (a symbolic link, "/dev/../dev/stdout", a descriptor number above 1 that
// was duplicated from them) is not recognised, and a command given it reads
// requests or writes between the responses. An argument that only happens
// to be spelled like one of the names (the id of a document) is refused
// too.
// Why the names and not the files: a request names a path for a command to
// open, in the working directory and with the links of the moment it runs;
// serve would have to resolve every argument of every request as a path to
// know more, a system call for each.
//
// Time: O(n) | Space: O(1), where n is the total length of args.
func streamOfProtocol(args []string) (arg, harm string, found bool) {
	for _, arg := range args {
		value := arg
		if strings.HasPrefix(arg, "-") {
			if _, after, ok := strings.Cut(arg, "="); ok {
				value = after
			}
		}
		for _, stream := range protocolStreams {
			if stream.path == value {
				return value, stream.harm, true
			}
		}
	}
	return "", "", false
}

// execute runs req as a CLI invocation in-process and returns its response:
// the exit code and the two streams of the command, and, when serve keeps a
// sidecar and it may be behind main, the outcome of the write-through.
//
// Guarantees: the arguments of serve (server.args) go before those of the
// request, so a flag the request sets wins (the last occurrence of a flag
// counts); the "stdin" of the request is the standard input of its command,
// and a request without one reads an empty input.
//
// Time: O(a + o) | Space: O(a + o), plus the command and the write-through
// (writeThrough), where a is the size of the arguments and o that of the
// output.
func (s *server) execute(ctx context.Context, req serveRequest) serveResponse {
	stdin := ""
	if req.Stdin != nil {
		stdin = *req.Stdin
	}
	var stdout, stderr bytes.Buffer
	result := s.invoke(ctx, slices.Concat(s.args, req.Args), strings.NewReader(stdin), &stdout, &stderr)

	response := serveResponse{ID: req.ID, ExitCode: result.Code}
	response.Stdout, response.StdoutEncoding = encodeStream(stdout.Bytes())
	response.Stderr, response.StderrEncoding = encodeStream(stderr.Bytes())
	if s.indexDB != "" {
		response.IndexSync = s.writeThrough(ctx, result)
	}
	return response
}

// invoke runs one CLI invocation with args on the streams given, on the
// dependencies of serve, and survives a panic: one bad request must not take
// down the process every later request depends on.
//
// Guarantees: a panic is logged with its stack and answered as an internal
// error (exit 1) on stderr, as JSON when args ask for it (argsRequestJSON).
// The logger of the process stays serve's: the tree of a request builds a
// logger of its own and hands it to nobody (RootOptions.logging). The
// request reads the environment serve was started in.
//
// Time: see runInvocation.
func (s *server) invoke(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) (result invocationResult) {
	defer func() {
		if recovered := recover(); recovered != nil {
			s.log.Error("serve: request panicked", "panic", recovered, "stack", string(debug.Stack()))
			result = invocationResult{Code: writePanic(stderr, recovered, args, s.env)}
		}
	}()
	return runInvocation(ctx, invocation{
		Args:    args,
		Stdin:   stdin,
		Stdout:  stdout,
		Stderr:  stderr,
		Env:     s.env,
		Prepare: s.prepare,
		Deps:    s.deps,
	})
}

// encodeStream returns data, the output of a command on one stream, as the
// string of a response and its encoding: as it is with no encoding when it
// is valid UTF-8, else base64 with serveStreamBase64, so that the bytes
// reach the client unchanged (encoding/json would replace invalid UTF-8 with
// U+FFFD).
//
// Time: O(n) | Space: O(n), where n is len(data).
func encodeStream(data []byte) (string, string) {
	if utf8.Valid(data) {
		return string(data), ""
	}
	return base64.StdEncoding.EncodeToString(data), serveStreamBase64
}

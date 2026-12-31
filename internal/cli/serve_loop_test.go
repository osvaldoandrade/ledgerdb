package cli

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// Tests of the request loop of serve (serve_loop.go) under a client that is
// ahead of it; serve_shutdown_test.go has the other ways the loop ends.

// TestServeAnswersOnlyTheRequestInFlightOfAHundredPipelined checks the stop
// of serve under a client that sends its requests ahead of the answers: a
// hundred lines are in the input when the first request is in flight and
// serve is told to stop, by a signal or by its context; serve answers that
// request and no other, every time. Before, the loop took at random the
// stop or the next line, both ready, and answered more than the request in
// flight in about half of the runs.
func TestServeAnswersOnlyTheRequestInFlightOfAHundredPipelined(t *testing.T) {
	var pipelined strings.Builder
	for i := 1; i <= 100; i++ {
		pipelined.WriteString(shutdownGet(fmt.Sprint(i)) + "\n")
	}
	for _, how := range []string{"a signal", "its context"} {
		t.Run(how, func(t *testing.T) {
			for round := 0; round < 25; round++ {
				srv := shutdownServer(t)
				held := &heldDocs{started: make(chan struct{}, 1), release: make(chan struct{})}
				srv.deps.Docs = held
				ctx, cancel := context.WithCancel(context.Background())
				stop := make(chan os.Signal, 1)
				out := newShutdownOut()
				done := make(chan error, 1)
				// The whole input is there before the loop starts, and its
				// reader holds every line of it when the first one runs.
				go func() { done <- srv.run(ctx, strings.NewReader(pipelined.String()), out, stop) }()

				testutil.Receive(t, "the first request to reach its use case", held.started)
				if how == "a signal" {
					stop <- os.Interrupt
				} else {
					cancel()
				}
				close(held.release)
				err := testutil.Receive(t, "serve to stop on "+how, done)
				cancel()
				if err != nil {
					t.Fatalf("round %d: serve stopped by %s returned %v, want nil", round, how, err)
				}
				if responses := passedResponses(t, out.String()); len(responses) != 1 || string(responses[0].ID) != "1" || responses[0].ExitCode != 0 {
					t.Fatalf("round %d: serve stopped by %s during the first of a hundred requests answered %d: %.300s; want that request alone",
						round, how, len(responses), out.String())
				}
			}
		})
	}
}

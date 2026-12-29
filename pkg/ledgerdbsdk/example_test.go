package ledgerdbsdk_test

import (
	"context"
	"fmt"
	"time"

	"github.com/osvaldoandrade/ledgerdb/pkg/ledgerdbsdk"
)

// ExampleOpen opens a client of a repository with its sidecar and the index
// watch on, lets the watch index the repository, syncs the sidecar once more
// on demand, and reads the document task_0001 of tasks twice: from the
// ledger, and from the sidecar with SQL.
//
// These are the steps of the program that used to live in tests/sdk_example,
// which was compiled and never run: here `go test` runs them and compares
// what they print. The program took its repository from LEDGERDB_REPO; the
// example makes its own (exampleRepo), and waits for the first report of
// the watch before it syncs, so that it prints the same on every run.
func ExampleOpen() {
	// A new repository without remote, holding one document. A program
	// opens the repository `ledgerdb init` created.
	repo, remove := exampleRepo()
	defer remove()

	cfg := ledgerdbsdk.DefaultConfig(repo)
	cfg.AutoWatch = true
	cfg.Index.Interval = 1 * time.Second

	// The watch lives as long as the context Open is given.
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	client, err := ledgerdbsdk.Open(ctx, cfg)
	if err != nil {
		fmt.Println("open:", err)
		return
	}
	defer func() { _ = client.Close() }()

	// The watch syncs at once, then every Index.Interval, and reports the
	// syncs that changed something.
	indexed := <-client.WatchResults()
	fmt.Printf("watch indexed %d document(s)\n", indexed.DocsUpserted)

	// A sync on demand, for a reader that cannot wait for the next round.
	if _, err := client.SyncIndex(ctx); err != nil {
		fmt.Println("index sync:", err)
	}

	doc, err := client.Get(ctx, "tasks", "task_0001")
	if err != nil {
		fmt.Println("get:", err)
	} else {
		// The id of a transaction is a ULID, new at every write, so the
		// example prints its length.
		fmt.Printf("ledger get tx=%d characters op=%s payload=%s\n", len(doc.TxID), doc.Op, doc.Payload)
	}

	rows, err := client.Query(ctx, "SELECT doc_id, payload FROM collection_tasks WHERE deleted = 0 LIMIT 5")
	if err != nil {
		fmt.Println("query:", err)
		return
	}
	defer func() { _ = rows.Close() }()

	for rows.Next() {
		var docID string
		var payload []byte
		if err := rows.Scan(&docID, &payload); err != nil {
			fmt.Println("scan:", err)
			return
		}
		fmt.Printf("index row doc_id=%s payload=%s\n", docID, payload)
	}
	if err := rows.Err(); err != nil {
		fmt.Println("rows:", err)
	}

	// Output:
	// watch indexed 1 document(s)
	// ledger get tx=26 characters op=put payload={"done":false,"title":"write the example"}
	// index row doc_id=task_0001 payload={"done":false,"title":"write the example"}
}

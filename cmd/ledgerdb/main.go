// Command ledgerdb is the LedgerDB command-line interface. It runs one
// invocation of the CLI through pkg/ledgerdb.Execute, the entry every
// program that embeds the CLI calls, and exits with the code it returns.
//
// Why nothing else here: the binary and the programs that embed the CLI run
// the same code, so they cannot drift apart.
package main

import (
	"os"

	"github.com/osvaldoandrade/ledgerdb/pkg/ledgerdb"
)

// main runs the invocation of the process arguments and exits with its code.
//
// Time: see ledgerdb.Execute.
func main() {
	os.Exit(ledgerdb.Execute())
}

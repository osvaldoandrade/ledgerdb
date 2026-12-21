package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/spf13/cobra"
)

func writeKV(out io.Writer, ui renderer, key, value string) error {
	_, err := fmt.Fprintf(out, "%s: %s\n", ui.key(key), value)
	return err
}

func colorOp(ui renderer, op string) string {
	switch op {
	case "put":
		return ui.ok(op)
	case "patch":
		return ui.warn(op)
	case "merge":
		return ui.accent(op)
	case "delete":
		return ui.err(op)
	default:
		return ui.dim(op)
	}
}

func rawJSON(data []byte) json.RawMessage {
	if len(data) == 0 {
		return nil
	}
	return json.RawMessage(data)
}

func readJSONInput(label, inline, filePath string) ([]byte, error) {
	inline = strings.TrimSpace(inline)
	filePath = strings.TrimSpace(filePath)
	if inline != "" && filePath != "" {
		return nil, fmt.Errorf("use either --%s or --file, not both", label)
	}
	if inline == "" && filePath == "" {
		return nil, fmt.Errorf("%s is required (use --%s or --file)", label, label)
	}
	if inline != "" {
		return []byte(inline), nil
	}
	data, err := os.ReadFile(filePath)
	if err != nil {
		return nil, fmt.Errorf("read %s file: %w", label, err)
	}
	return data, nil
}

func runHelp(cmd *cobra.Command, _ []string) error {
	return cmd.Help()
}

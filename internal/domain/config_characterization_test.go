package domain

import "testing"

// TestStreamLayoutAndHistoryModeValues pins the text of the layout and
// history mode values and which of them is the default. These strings are
// written to db.yaml (stream_layout, history_mode) and typed by users on the
// command line (--layout, --history-mode), so a refactor that renamed a value
// or changed a default would make existing manifests unreadable or create new
// repositories differently.
func TestStreamLayoutAndHistoryModeValues(t *testing.T) {
	tests := []struct{ name, got, want string }{
		{"StreamLayoutFlat", string(StreamLayoutFlat), "flat"},
		{"StreamLayoutSharded", string(StreamLayoutSharded), "sharded"},
		{"DefaultStreamLayout", string(DefaultStreamLayout), "sharded"},
		{"HistoryModeAppend", string(HistoryModeAppend), "append"},
		{"HistoryModeAmend", string(HistoryModeAmend), "amend"},
		{"DefaultHistoryMode", string(DefaultHistoryMode), "append"},
	}
	for _, tc := range tests {
		if tc.got != tc.want {
			t.Errorf("%s = %q, want %q", tc.name, tc.got, tc.want)
		}
	}
}

// TestStreamLayoutIsValid pins that exactly "flat" and "sharded" are valid:
// the comparison is case sensitive and does not trim. A refactor that made it
// lenient would let a value into the manifest that older releases reject.
func TestStreamLayoutIsValid(t *testing.T) {
	tests := []struct {
		layout StreamLayout
		want   bool
	}{
		{"flat", true},
		{"sharded", true},
		{"", false},
		{"FLAT", false},
		{"Sharded", false},
		{" flat", false},
		{"flat ", false},
		{"bogus", false},
	}
	for _, tc := range tests {
		if got := tc.layout.IsValid(); got != tc.want {
			t.Errorf("StreamLayout(%q).IsValid() = %v, want %v", tc.layout, got, tc.want)
		}
	}
}

// TestHistoryModeIsValid pins that exactly "append" and "amend" are valid,
// case sensitive and untrimmed, for the same reason as the stream layout.
func TestHistoryModeIsValid(t *testing.T) {
	tests := []struct {
		mode HistoryMode
		want bool
	}{
		{"append", true},
		{"amend", true},
		{"", false},
		{"APPEND", false},
		{"Amend", false},
		{" amend", false},
		{"amend ", false},
		{"bogus", false},
	}
	for _, tc := range tests {
		if got := tc.mode.IsValid(); got != tc.want {
			t.Errorf("HistoryMode(%q).IsValid() = %v, want %v", tc.mode, got, tc.want)
		}
	}
}

// TestParseStreamLayoutValuesAndErrors pins the parser behind the --layout
// flag and the stream_layout key of db.yaml: surrounding white space is
// trimmed (strings.TrimSpace, so Unicode spaces too), the value is case
// sensitive, an empty value has its own error, and the error for an invalid
// value repeats the value as it was given, untrimmed. On error the result is
// "", not the default. The texts reach the user as they are, so a refactor
// that reworded them, trimmed the echo, or returned the default with the
// error would change what the CLI prints and what callers fall back to.
func TestParseStreamLayoutValuesAndErrors(t *testing.T) {
	tests := []struct {
		in      string
		want    StreamLayout
		wantErr string
	}{
		{in: "flat", want: StreamLayoutFlat},
		{in: "sharded", want: StreamLayoutSharded},
		{in: "  flat  ", want: StreamLayoutFlat},
		{in: "\tsharded\r\n", want: StreamLayoutSharded},
		{in: "\u00a0flat\u00a0", want: StreamLayoutFlat},
		{in: "", wantErr: "stream layout is required"},
		{in: "   ", wantErr: "stream layout is required"},
		{in: "\t\n", wantErr: "stream layout is required"},
		{in: "FLAT", wantErr: "invalid stream layout: FLAT"},
		{in: "Sharded", wantErr: "invalid stream layout: Sharded"},
		{in: "bogus", wantErr: "invalid stream layout: bogus"},
		{in: "  bogus  ", wantErr: "invalid stream layout:   bogus  "},
		{in: "fl at", wantErr: "invalid stream layout: fl at"},
		{in: "flat,sharded", wantErr: "invalid stream layout: flat,sharded"},
		{in: "shard", wantErr: "invalid stream layout: shard"},
		{in: "nested", wantErr: "invalid stream layout: nested"},
		{in: "default", wantErr: "invalid stream layout: default"},
	}
	for _, tc := range tests {
		got, err := ParseStreamLayout(tc.in)
		if got != tc.want {
			t.Errorf("ParseStreamLayout(%q) = %q, want %q", tc.in, got, tc.want)
		}
		if text := errorText(err); text != tc.wantErr {
			t.Errorf("ParseStreamLayout(%q) error = %q, want %q", tc.in, text, tc.wantErr)
		}
	}
}

// TestParseHistoryModeValuesAndErrors pins the parser behind --history-mode
// and the history_mode key of db.yaml. It behaves like the stream layout
// parser: trims, is case sensitive, has one error for an empty value and one
// that repeats an invalid value untrimmed, and returns "" with an error. A
// refactor that reworded the errors or merged the two parsers with a
// different rule would change what the user reads.
func TestParseHistoryModeValuesAndErrors(t *testing.T) {
	tests := []struct {
		in      string
		want    HistoryMode
		wantErr string
	}{
		{in: "append", want: HistoryModeAppend},
		{in: "amend", want: HistoryModeAmend},
		{in: "  append  ", want: HistoryModeAppend},
		{in: "\tamend\r\n", want: HistoryModeAmend},
		{in: "\u00a0amend\u00a0", want: HistoryModeAmend},
		{in: "", wantErr: "history mode is required"},
		{in: "   ", wantErr: "history mode is required"},
		{in: "\t\n", wantErr: "history mode is required"},
		{in: "APPEND", wantErr: "invalid history mode: APPEND"},
		{in: "Amend", wantErr: "invalid history mode: Amend"},
		{in: "bogus", wantErr: "invalid history mode: bogus"},
		{in: "  bogus  ", wantErr: "invalid history mode:   bogus  "},
		{in: "am end", wantErr: "invalid history mode: am end"},
		{in: "append,amend", wantErr: "invalid history mode: append,amend"},
		{in: "append-only", wantErr: "invalid history mode: append-only"},
		{in: "rewrite", wantErr: "invalid history mode: rewrite"},
		{in: "default", wantErr: "invalid history mode: default"},
	}
	for _, tc := range tests {
		got, err := ParseHistoryMode(tc.in)
		if got != tc.want {
			t.Errorf("ParseHistoryMode(%q) = %q, want %q", tc.in, got, tc.want)
		}
		if text := errorText(err); text != tc.wantErr {
			t.Errorf("ParseHistoryMode(%q) error = %q, want %q", tc.in, text, tc.wantErr)
		}
	}
}

// TestNormalizeStreamLayout pins the lenient counterpart of the parser: a
// valid layout is returned as it is and everything else, the empty value and
// a valid word with a space or in another case included, becomes the default
// "sharded" without an error. Unlike ParseStreamLayout it does not trim. The
// constructors of the document use cases (doc.NewGetService, NewLogService,
// and the write services through newWriter) and the SDK run the layout they
// are given through it before any path is computed, so a refactor that made
// it trim, or fall back to flat, would change the path of documents.
func TestNormalizeStreamLayout(t *testing.T) {
	tests := []struct{ in, want StreamLayout }{
		{"flat", "flat"},
		{"sharded", "sharded"},
		{"", "sharded"},
		{"bogus", "sharded"},
		{" flat", "sharded"},
		{"flat ", "sharded"},
		{"FLAT", "sharded"},
	}
	for _, tc := range tests {
		if got := NormalizeStreamLayout(tc.in); got != tc.want {
			t.Errorf("NormalizeStreamLayout(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

// TestNormalizeHistoryMode pins that a valid mode is returned as it is and
// everything else becomes the default "append", without trimming and without
// an error. A refactor that made an unknown mode fall back to amend, or fail,
// would change how commits are written for a repository with a damaged or
// absent history_mode.
func TestNormalizeHistoryMode(t *testing.T) {
	tests := []struct{ in, want HistoryMode }{
		{"append", "append"},
		{"amend", "amend"},
		{"", "append"},
		{"bogus", "append"},
		{" amend", "append"},
		{"amend ", "append"},
		{"AMEND", "append"},
	}
	for _, tc := range tests {
		if got := NormalizeHistoryMode(tc.in); got != tc.want {
			t.Errorf("NormalizeHistoryMode(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

// errorText returns the text of err, or "" for a nil error, so a table can
// hold the expected text of both outcomes in one column.
func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

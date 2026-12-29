package domain

import (
	"fmt"
	"strings"
)

// StreamLayout decides where the directories of a document sit under
// documents/ and state/: right inside the collection ("flat"), or two levels
// deeper, in directories named after the first two and the next two hex
// digits of the document hash ("sharded"), so that no git tree of a large
// collection grows past about 256 entries.
//
// Invariants: the two values are the text of the stream_layout key of
// db.yaml and of the --layout flag, so they are part of the format. A value
// is valid only when it is exactly one of them: case sensitive, untrimmed.
// Concurrency: a string value; safe to share.
type StreamLayout string

// The two stream layouts.
const (
	StreamLayoutFlat    StreamLayout = "flat"
	StreamLayoutSharded StreamLayout = "sharded"
)

// DefaultStreamLayout is the layout of a new repository and the one
// NormalizeStreamLayout and the path functions fall back to. A version 1
// manifest without stream_layout is the exception: it means flat (see
// Manifest.WithDefaults).
const DefaultStreamLayout = StreamLayoutSharded

// IsValid reports whether layout is exactly "flat" or "sharded".
//
// Why exact: older releases refuse any other value in db.yaml, so a lenient
// test would let in a manifest they cannot open.
// Concurrency: pure; safe from any goroutine.
func (layout StreamLayout) IsValid() bool {
	return layout == StreamLayoutFlat || layout == StreamLayoutSharded
}

// ParseStreamLayout reads a layout as a user typed it, in the --layout flag
// or in the stream_layout key of db.yaml: surrounding white space (Unicode
// spaces included) is trimmed, and case is kept.
//
// Guarantees: a valid layout, or "" with an error, never the default.
// Errors: "stream layout is required" for a blank value, otherwise
// "invalid stream layout: <value>" (see settingError); no sentinel matches.
// Concurrency: pure; safe from any goroutine.
//
// Time: O(n) | Space: O(1), O(n) on error, where n is len(value).
func ParseStreamLayout(value string) (StreamLayout, error) {
	layout := StreamLayout(strings.TrimSpace(value))
	if !layout.IsValid() {
		return "", settingError("stream layout", value, layout == "")
	}
	return layout, nil
}

// NormalizeStreamLayout returns layout when it is valid and
// DefaultStreamLayout otherwise, without an error.
//
// Why lenient: the constructors of the use cases take a layout and cannot
// fail; an empty or unknown layout, such as an option left at its zero
// value, means the default. Deliberate compatibility: unlike
// ParseStreamLayout it does not trim, so " flat" becomes "sharded".
// Concurrency: pure; safe from any goroutine.
func NormalizeStreamLayout(layout StreamLayout) StreamLayout {
	if layout.IsValid() {
		return layout
	}
	return DefaultStreamLayout
}

// HistoryMode decides what a write does to the history of main. "append"
// commits on top of main and adds a transaction file to the document's
// stream, chained to the previous one, so every revision stays readable.
// "amend" replaces the document's single transaction file, tx/current.txpb,
// and makes every commit a new root without parent, so only the latest state
// of each document stays reachable.
//
// Invariants: the two values are the text of the history_mode key of db.yaml
// and of the --history-mode flag, so they are part of the format. A value is
// valid only when it is exactly one of them: case sensitive, untrimmed.
// Concurrency: a string value; safe to share.
type HistoryMode string

// The two history modes.
const (
	HistoryModeAppend HistoryMode = "append"
	HistoryModeAmend  HistoryMode = "amend"
)

// DefaultHistoryMode is the history mode of a new repository and of a
// manifest without history_mode, and the one NormalizeHistoryMode falls back
// to.
const DefaultHistoryMode = HistoryModeAppend

// IsValid reports whether mode is exactly "append" or "amend", for the reason
// StreamLayout.IsValid gives.
//
// Concurrency: pure; safe from any goroutine.
func (mode HistoryMode) IsValid() bool {
	return mode == HistoryModeAppend || mode == HistoryModeAmend
}

// ParseHistoryMode reads a history mode as a user typed it, in the
// --history-mode flag or in the history_mode key of db.yaml, under the rules
// of ParseStreamLayout.
//
// Guarantees: a valid mode, or "" with an error, never the default.
// Errors: "history mode is required" for a blank value, otherwise
// "invalid history mode: <value>" (see settingError); no sentinel matches.
// Concurrency: pure; safe from any goroutine.
//
// Time: O(n) | Space: O(1), O(n) on error, where n is len(value).
func ParseHistoryMode(value string) (HistoryMode, error) {
	mode := HistoryMode(strings.TrimSpace(value))
	if !mode.IsValid() {
		return "", settingError("history mode", value, mode == "")
	}
	return mode, nil
}

// NormalizeHistoryMode returns mode when it is valid and DefaultHistoryMode
// otherwise, without an error and without trimming, for the reasons
// NormalizeStreamLayout gives.
//
// Concurrency: pure; safe from any goroutine.
func NormalizeHistoryMode(mode HistoryMode) HistoryMode {
	if mode.IsValid() {
		return mode
	}
	return DefaultHistoryMode
}

// settingError builds the error of a repository setting, named by what, that
// failed to parse; blank tells a value that trimmed to nothing from one that
// is not a valid setting.
//
// Guarantees: "<what> is required" when blank, otherwise
// "invalid <what>: <value>", a plain error that no sentinel matches.
// Deliberate compatibility: value is quoted as the user gave it, untrimmed,
// because earlier releases printed it so.
// Concurrency: pure; safe from any goroutine.
// Why one function: both parsers must keep the same wording, so it is written
// once.
//
// Time: O(n) | Space: O(n), where n is len(what) + len(value).
func settingError(what, value string, blank bool) error {
	if blank {
		return fmt.Errorf("%s is required", what)
	}
	return fmt.Errorf("invalid %s: %s", what, value)
}

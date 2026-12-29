package telemetry

import (
	"encoding/binary"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"
)

// This file writes a family in the exposition formats of a scrape, byte for
// byte as prometheus/common v0.72 (expfmt) and protobuf-go wrote the dto
// values client_golang v1.25 made of the same collectors. Every function
// appends to b and returns the extended slice; none fails.

// appendText appends fam in the text format 0.0.4, as
// expfmt.MetricFamilyToText wrote it: the HELP line (backslashes and line
// feeds escaped), the TYPE line, then one line per sample; a histogram has
// a line per bucket, with le, then +Inf, _sum and _count.
//
// Time: O(e) | Space: O(e), where e is the size of the text.
func appendText(b []byte, fam *family) []byte {
	b = append(b, "# HELP "...)
	b = append(b, fam.name...)
	b = append(b, ' ')
	b = appendTextEscaped(b, fam.help, false)
	b = append(b, "\n# TYPE "...)
	b = append(b, fam.name...)
	b = append(b, ' ')
	b = append(b, fam.kind.String()...)
	b = append(b, '\n')
	for i := range fam.series {
		s := &fam.series[i]
		if fam.kind != histogramKind {
			b = appendTextSample(b, fam, s, "", nil, s.value)
			continue
		}
		var le [24]byte
		for j, bound := range s.bounds {
			b = appendTextSample(b, fam, s, "_bucket", appendTextFloat(le[:0], bound), float64(s.counts[j]))
		}
		b = appendTextSample(b, fam, s, "_bucket", appendTextFloat(le[:0], math.Inf(1)), float64(s.count))
		b = appendTextSample(b, fam, s, "_sum", nil, s.sum)
		b = appendTextSample(b, fam, s, "_count", nil, float64(s.count))
	}
	return b
}

// appendTextSample appends one sample line of the text format: the name of
// fam with suffix, the labels of s in braces with le after them when le is
// not nil (a bucket's bound, formatted), and v. A sample without labels and
// without le has no braces.
//
// Time: O(l) | Space: O(l), where l is the length of the line.
func appendTextSample(b []byte, fam *family, s *series, suffix string, le []byte, v float64) []byte {
	b = append(b, fam.name...)
	b = append(b, suffix...)
	if len(fam.labels) > 0 || le != nil {
		sep := byte('{')
		for i, name := range fam.labels {
			b = append(b, sep)
			b = append(b, name...)
			b = append(b, `="`...)
			b = appendTextEscaped(b, s.values[i], true)
			b = append(b, '"')
			sep = ','
		}
		if le != nil {
			b = append(b, sep)
			b = append(b, `le="`...)
			b = append(b, le...)
			b = append(b, '"')
		}
		b = append(b, '}')
	}
	b = append(b, ' ')
	b = appendTextFloat(b, v)
	return append(b, '\n')
}

// appendTextEscaped appends s with each backslash and line feed escaped
// (\\ and \n), and each double quote too (\") when quoted: label values are
// quoted, help texts are not.
//
// Time: O(n) | Space: O(n), where n is len(s).
func appendTextEscaped(b []byte, s string, quoted bool) []byte {
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '\\':
			b = append(b, `\\`...)
		case c == '\n':
			b = append(b, `\n`...)
		case c == '"' && quoted:
			b = append(b, `\"`...)
		default:
			b = append(b, c)
		}
	}
	return b
}

// appendTextFloat appends v as the text format writes a number: Go's
// shortest 'g' form (1e+06, +Inf, -Inf, NaN), with 0 for a negative zero, as
// expfmt's writeFloat did.
func appendTextFloat(b []byte, v float64) []byte {
	if v == 0 {
		return append(b, '0')
	}
	return strconv.AppendFloat(b, v, 'g', -1, 64)
}

// appendProto appends fam as an io.prometheus.client.MetricFamily message
// of the protobuf binary format, as protobuf-go marshalled client_golang's
// dto: the fields in field-number order, every optional field client_golang
// set (zeros included), and no other. A family has its name, help, type and
// metrics; a metric its labels and one of a gauge (value), a counter (value,
// created timestamp) or a histogram (count, sum, the buckets with their
// cumulative counts and bounds, created timestamp).
//
// Time: O(e) | Space: O(e), where e is the size of the message; a nested
// message of 128 bytes or more is moved once (see closeMessage).
func appendProto(b []byte, fam *family) []byte {
	b = protowire.AppendTag(b, 1, protowire.BytesType)
	b = protowire.AppendString(b, fam.name)
	b = protowire.AppendTag(b, 2, protowire.BytesType)
	b = protowire.AppendString(b, fam.help)
	b = protowire.AppendTag(b, 3, protowire.VarintType)
	b = protowire.AppendVarint(b, uint64(fam.kind))
	for i := range fam.series {
		s := &fam.series[i]
		var metric, value, sub int
		b, metric = openMessage(b, 4)
		for j, name := range fam.labels {
			b, sub = openMessage(b, 1)
			b = protowire.AppendTag(b, 1, protowire.BytesType)
			b = protowire.AppendString(b, name)
			b = protowire.AppendTag(b, 2, protowire.BytesType)
			b = protowire.AppendString(b, s.values[j])
			b = closeMessage(b, sub)
		}
		switch fam.kind {
		case gaugeKind:
			b, value = openMessage(b, 2)
			b = appendDouble(b, 1, s.value)
		case counterKind:
			b, value = openMessage(b, 3)
			b = appendDouble(b, 1, s.value)
			b = appendTimestamp(b, 3, s.created)
		default:
			b, value = openMessage(b, 7)
			b = protowire.AppendTag(b, 1, protowire.VarintType)
			b = protowire.AppendVarint(b, s.count)
			b = appendDouble(b, 2, s.sum)
			for j, bound := range s.bounds {
				b, sub = openMessage(b, 3)
				b = protowire.AppendTag(b, 1, protowire.VarintType)
				b = protowire.AppendVarint(b, s.counts[j])
				b = appendDouble(b, 2, bound)
				b = closeMessage(b, sub)
			}
			b = appendTimestamp(b, 15, s.created)
		}
		b = closeMessage(b, value)
		b = closeMessage(b, metric)
	}
	return b
}

// appendDouble appends v as the double field num.
func appendDouble(b []byte, num protowire.Number, v float64) []byte {
	b = protowire.AppendTag(b, num, protowire.Fixed64Type)
	return protowire.AppendFixed64(b, math.Float64bits(v))
}

// appendTimestamp appends t as the google.protobuf.Timestamp field num, as
// timestamppb.New made it: its Unix seconds and its nanoseconds, each left
// out when zero (proto3).
func appendTimestamp(b []byte, num protowire.Number, t time.Time) []byte {
	b, start := openMessage(b, num)
	if sec := t.Unix(); sec != 0 {
		b = protowire.AppendTag(b, 1, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(sec))
	}
	if nsec := t.Nanosecond(); nsec != 0 {
		b = protowire.AppendTag(b, 2, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(nsec))
	}
	return closeMessage(b, start)
}

// openMessage appends the tag of the message field num and one byte for
// the message's length, and returns where the message starts; the caller
// appends the message and then calls closeMessage with that position.
func openMessage(b []byte, num protowire.Number) ([]byte, int) {
	b = protowire.AppendTag(b, num, protowire.BytesType)
	b = append(b, 0)
	return b, len(b)
}

// closeMessage writes the length of the message that starts at start and
// runs to the end of b into the byte openMessage reserved before it. A
// length of 128 or more needs a longer varint, so the message moves right
// to make room for it.
//
// Requires: b[start-1] is the byte openMessage reserved.
//
// Time: O(n) when the message moves, else O(1) | Space: O(1) amortized,
// where n is the length of the message.
func closeMessage(b []byte, start int) []byte {
	n := len(b) - start
	if extra := protowire.SizeVarint(uint64(n)) - 1; extra > 0 {
		b = append(b, make([]byte, extra)...)
		copy(b[start+extra:], b[start:start+n])
	}
	binary.PutUvarint(b[start-1:], uint64(n))
	return b
}

// textproto writes the protobuf text format of a message, as protobuf-go's
// text encoder (prototext) did, on one line or, when multi, with one field
// per line indented by two spaces per level of nesting.
//
// Invariants: last is the kind of the last token written (0 before the
// first): one of the tok constants.
// Why no random spaces: protobuf-go adds an extra space after some tokens
// in about half of its builds (internal/detrand hashes the binary) to keep
// its output from being relied on byte for byte. This writes the form
// without them, which protobuf-go writes in the other half.
type textproto struct {
	b     []byte
	multi bool
	depth int  // levels of nesting, for the indent of a line
	last  byte // tokName, tokScalar, tokOpen or tokClose
}

// The kinds of token of the protobuf text format, as protobuf-go tells them
// apart to place spaces and line breaks.
const (
	tokName   byte = 1 + iota // a field name and its colon
	tokScalar                 // a value
	tokOpen                   // the brace that opens a message
	tokClose                  // the brace that closes it
)

// space writes what protobuf-go's text encoder (prepareNext) put before a
// token of kind next. On one line: a space before a field name that follows
// a value or a closing brace. On many lines: a space after a field name, a
// line break with one more indent after an opening brace (unless the
// message is empty), and a line break after a value or a closing brace,
// with one indent less before a closing brace.
//
// Time: O(d) | Space: O(d), where d is the depth of nesting.
func (e *textproto) space(next byte) {
	last := e.last
	e.last = next
	switch {
	case !e.multi:
		if (last == tokScalar || last == tokClose) && next == tokName {
			e.b = append(e.b, ' ')
		}
		return
	case last == tokName:
		e.b = append(e.b, ' ')
		return
	case last == tokOpen && next != tokClose:
		e.depth++
	case last == tokScalar || last == tokClose:
		if next == tokClose {
			e.depth--
		}
	default:
		return
	}
	e.b = append(e.b, '\n')
	for range e.depth {
		e.b = append(e.b, "  "...)
	}
}

// key writes the name of a field and its colon, and the space before the
// token of kind next that follows it.
//
// Time: O(d) | Space: O(d), where d is the depth of nesting.
func (e *textproto) key(name string, next byte) {
	e.space(tokName)
	e.b = append(e.b, name...)
	e.b = append(e.b, ':')
	e.space(next)
}

// open writes the name of a message field and the brace that opens it.
//
// Time: O(d) | Space: O(d), where d is the depth of nesting.
func (e *textproto) open(name string) {
	e.key(name, tokOpen)
	e.b = append(e.b, '{')
}

// close writes the brace that closes the innermost open message.
//
// Time: O(d) | Space: O(d), where d is the depth of nesting.
func (e *textproto) close() {
	e.space(tokClose)
	e.b = append(e.b, '}')
}

// str writes the string field name with value v, quoted and escaped as
// protobuf-go's text encoder did (appendString, without ASCII output): a
// double quote and a backslash take a backslash, a line feed, carriage
// return and tab are \n, \r and \t, any other control character, DEL and a
// byte that is not UTF-8 are \x with two hex digits, a C1 control character
// (U+0080 to U+009F) is \u with four, and any other character is kept.
//
// Time: O(n + d) | Space: O(n + d), where n is len(v) and d the depth of
// nesting.
func (e *textproto) str(name, v string) {
	const hex = "0123456789abcdef"
	e.key(name, tokScalar)
	e.b = append(e.b, '"')
	for len(v) > 0 {
		r, n := utf8.DecodeRuneInString(v)
		switch {
		case r == '"' || r == '\\':
			e.b = append(e.b, '\\', byte(r))
		case r == '\n':
			e.b = append(e.b, `\n`...)
		case r == '\r':
			e.b = append(e.b, `\r`...)
		case r == '\t':
			e.b = append(e.b, `\t`...)
		case r < ' ' || r == 0x7f || r == utf8.RuneError && n == 1:
			e.b = append(e.b, '\\', 'x', hex[v[0]>>4], hex[v[0]&15])
		case r >= 0x80 && r <= 0x9f:
			e.b = append(e.b, '\\', 'u', '0', '0', hex[r>>4], hex[r&15])
		default:
			e.b = append(e.b, v[:n]...)
		}
		v = v[n:]
	}
	e.b = append(e.b, '"')
}

// num writes the double field name with value v: Go's shortest 'g' form,
// or nan, inf and -inf.
//
// Time: O(d) | Space: O(d), where d is the depth of nesting.
func (e *textproto) num(name string, v float64) {
	e.key(name, tokScalar)
	switch {
	case math.IsNaN(v):
		e.b = append(e.b, "nan"...)
	case math.IsInf(v, 1):
		e.b = append(e.b, "inf"...)
	case math.IsInf(v, -1):
		e.b = append(e.b, "-inf"...)
	default:
		e.b = strconv.AppendFloat(e.b, v, 'g', -1, 64)
	}
}

// uint writes the unsigned integer field name with value v.
//
// Time: O(d) | Space: O(d), where d is the depth of nesting.
func (e *textproto) uint(name string, v uint64) {
	e.key(name, tokScalar)
	e.b = strconv.AppendUint(e.b, v, 10)
}

// timestamp writes the google.protobuf.Timestamp field name with t: its
// Unix seconds and nanoseconds, each left out when zero.
//
// Time: O(d) | Space: O(d), where d is the depth of nesting.
func (e *textproto) timestamp(name string, t time.Time) {
	e.open(name)
	if sec := t.Unix(); sec != 0 {
		e.key("seconds", tokScalar)
		e.b = strconv.AppendInt(e.b, sec, 10)
	}
	if nsec := t.Nanosecond(); nsec != 0 {
		e.key("nanos", tokScalar)
		e.b = strconv.AppendInt(e.b, int64(nsec), 10)
	}
	e.close()
}

// appendTextproto appends fam as an io.prometheus.client.MetricFamily
// message in the protobuf text format, on many lines when multi (the
// encoding=text format, prototext.Format) or on one (encoding=compact-text,
// the message's String method), with the fields of appendProto in the
// order the .proto file declares them, which is the same here. A non-empty
// message on many lines ends with a line feed, as prototext ended it.
//
// Time: O(e) | Space: O(e), where e is the size of the text.
func appendTextproto(b []byte, fam *family, multi bool) []byte {
	e := textproto{b: b, multi: multi}
	e.str("name", fam.name)
	e.str("help", fam.help)
	e.key("type", tokScalar)
	e.b = append(e.b, strings.ToUpper(fam.kind.String())...) // COUNTER, GAUGE, HISTOGRAM
	for i := range fam.series {
		s := &fam.series[i]
		e.open("metric")
		for j, name := range fam.labels {
			e.open("label")
			e.str("name", name)
			e.str("value", s.values[j])
			e.close()
		}
		switch fam.kind {
		case gaugeKind:
			e.open("gauge")
			e.num("value", s.value)
		case counterKind:
			e.open("counter")
			e.num("value", s.value)
			e.timestamp("created_timestamp", s.created)
		default:
			e.open("histogram")
			e.uint("sample_count", s.count)
			e.num("sample_sum", s.sum)
			for j, bound := range s.bounds {
				e.open("bucket")
				e.uint("cumulative_count", s.counts[j])
				e.num("upper_bound", bound)
				e.close()
			}
			e.timestamp("created_timestamp", s.created)
		}
		e.close()
		e.close()
	}
	if multi {
		e.b = append(e.b, '\n')
	}
	return e.b
}

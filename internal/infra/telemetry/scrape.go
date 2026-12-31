package telemetry

import (
	"compress/gzip"
	"encoding/binary"
	"io"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
)

// This file answers a scrape the way client_golang's promhttp handler did
// (HandlerFor with the registry as HandlerOpts.Registry and no other
// option, client_golang v1.25, prometheus/common v0.72): the same format for
// every Accept header, the same compression for every Accept-Encoding
// header, the same headers and status, and the same bytes written in the
// same pieces, so even the HTTP framing of a response is unchanged.

// format is an exposition format a scrape can be answered in. Its value is
// its rank in the preference order of promhttp's negotiation
// (expfmt.DefaultAcceptedFormats), which is the order of formats.
type format int

const (
	fmtProtoDelim   format = iota // the delimited protobuf format
	fmtProtoText                  // the protobuf text format, one field per line
	fmtProtoCompact               // the protobuf text format on one line
	fmtText                       // the text format 0.0.4
)

// formats holds, for each format in order of preference, its Content-Type
// without the escaping parameter and, for the protobuf formats, the value
// the encoding parameter of an Accept clause must have to ask for it.
// Read-only.
var formats = [...]struct{ contentType, encoding string }{
	fmtProtoDelim:   {"application/vnd.google.protobuf; proto=io.prometheus.client.MetricFamily; encoding=delimited", "delimited"},
	fmtProtoText:    {"application/vnd.google.protobuf; proto=io.prometheus.client.MetricFamily; encoding=text", "text"},
	fmtProtoCompact: {"application/vnd.google.protobuf; proto=io.prometheus.client.MetricFamily; encoding=compact-text", "compact-text"},
	fmtText:         {"text/plain; version=0.0.4; charset=utf-8", ""},
}

// serve answers a scrape of /metrics: it gathers the families, negotiates
// the format and the compression, and writes every family, or those the
// name[] query parameters name, in name order.
//
// Guarantees: status 200 for every request, of any method; the headers
// promhttp set (Vary: Accept, then Vary: Accept-Encoding, Content-Type with
// the escaping parameter, Content-Encoding: gzip when compressed); a
// compressed body is a whole gzip stream even when no family is written.
// When a write fails, the rest of the response is dropped and
// promhttp_metric_handler_errors_total{cause="encoding"} counts one, as
// promhttp counted a failed encoding.
// Requires: Server registered handlerErrors, as every route to serve does.
// Concurrency: any number of scrapes may run at once and with the observer
// methods; gather and the error count take mu, the encoding holds no lock.
// Why no failed gathering: client_golang's Gather failed only on
// inconsistent collectors (a duplicate series, a label value that is not
// UTF-8, a collector that panics), which these never were, so promhttp's
// 500 and its cause="gathering" count never happened; that series stays 0.
//
// Time: O(s·log s + o + r·log r) | Space: O(s + o + r), where s is the
// number of series, o the size of the response and r the size of the
// request's Accept and Accept-Encoding headers and of its query (negotiate
// sorts the clauses of Accept).
func (m *Metrics) serve(w http.ResponseWriter, r *http.Request) {
	fams := m.gather()
	f, escaping := negotiate(r.Header.Get("Accept"))
	header := w.Header()
	header.Add("Vary", "Accept")
	header.Add("Vary", "Accept-Encoding")
	header.Set("Content-Type", formats[f].contentType+"; escaping="+escaping)
	out := io.Writer(w)
	if acceptsGzip(r.Header["Accept-Encoding"]) {
		gz := m.gzips.Get().(*gzip.Writer)
		gz.Reset(w)
		defer func() {
			_ = gz.Close() // promhttp ignored it too: the status is sent by then
			m.gzips.Put(gz)
		}()
		header.Set("Content-Encoding", "gzip")
		out = gz
	}
	names := r.URL.Query()["name[]"]
	var buf []byte
	for i := range fams {
		if len(names) > 0 && !slices.Contains(names, fams[i].name) {
			continue
		}
		if err := writeFamily(out, &buf, &fams[i], f); err != nil {
			m.mu.Lock()
			m.handlerErrors[[2]string{"encoding"}].value++
			m.mu.Unlock()
			return
		}
	}
}

// writeFamily encodes fam in format f into *buf, which it reuses and keeps,
// and writes it to w in the pieces promhttp's encoders wrote: the text
// format in pieces of at most 4096 bytes (expfmt wrote through a pooled
// 4096-byte bufio.Writer, flushed at the end of each family), the delimited
// protobuf as its length and then the message (protodelim.MarshalTo), and
// the protobuf text formats in one write with a newline after it
// (fmt.Fprintln).
//
// Errors: the first error of w, as it is; nothing more is written after it.
// Concurrency: no shared state.
// Why the pieces matter: they decide how net/http frames the response
// (Content-Length or chunks, and the chunks' sizes) and where a write to a
// client that went away fails. One case differs: right after a flush,
// expfmt handed a single string of over 4096 bytes straight to an
// uncompressed response; only a label value that long could be one, and
// LedgerDB's collection names have at most 128 bytes. The bytes stay the
// same.
//
// Time: O(e) | Space: O(e), where e is the size of the encoded family.
func writeFamily(w io.Writer, buf *[]byte, fam *family, f format) error {
	var err error
	switch f {
	case fmtText:
		*buf = appendText((*buf)[:0], fam)
		for p := *buf; err == nil && len(p) > 0; p = p[min(len(p), 4096):] {
			_, err = w.Write(p[:min(len(p), 4096)])
		}
	case fmtProtoDelim:
		*buf = appendProto((*buf)[:0], fam)
		var size [binary.MaxVarintLen64]byte
		if _, err = w.Write(size[:binary.PutUvarint(size[:], uint64(len(*buf)))]); err == nil {
			_, err = w.Write(*buf)
		}
	default:
		*buf = append(appendTextproto((*buf)[:0], fam, f == fmtProtoText), '\n')
		_, err = w.Write(*buf)
	}
	return err
}

// clause is one media range of an Accept header as goautoneg.ParseAccept
// parsed it: its type and subtype, its quality, and the parameters the
// negotiation reads (the others are dropped).
type clause struct {
	typ, sub                           string
	q                                  float64
	version, proto, encoding, escaping string
}

// negotiate picks the format of a scrape from its Accept header, and the
// value of the escaping parameter of its Content-Type, as
// expfmt.NegotiateAccept did with the default formats: the first clause, in
// the order parseAccept sorts them, that matches a format, trying the
// formats in order of preference, decides; without one, the text format.
// The escaping is "underscores", or the last valid escaping parameter
// (allow-utf-8, underscores, dots or values) of the clauses read up to the
// decision, matching or not.
//
// Concurrency: pure; safe from any goroutine.
// Why only the Content-Type carries the escaping: it changes how names that
// are not valid in the legacy syntax are written, and every name here is.
//
// Time: O(a·log a) | Space: O(a), where a is the length of accept.
func negotiate(accept string) (format, string) {
	escaping := "underscores"
	for _, c := range parseAccept(accept) {
		switch c.escaping {
		case "allow-utf-8", "underscores", "dots", "values":
			escaping = c.escaping
		}
		for f := range formats {
			if c.matches(format(f)) {
				return format(f), escaping
			}
		}
	}
	return fmtText, escaping
}

// matches reports whether c asks for format f, as expfmt's matchFormat
// decided: its type and subtype are f's or "*", and so are the parameters f
// has (charset aside), with version 0.0.4 assumed for text/plain without
// one; a parameter f does not have does not matter.
//
// Concurrency: pure.
func (c *clause) matches(f format) bool {
	if f == fmtText {
		version := c.version
		if version == "" && c.typ == "text" && c.sub == "plain" {
			version = "0.0.4"
		}
		return (c.typ == "*" || c.typ == "text") && (c.sub == "*" || c.sub == "plain") && version == "0.0.4"
	}
	return (c.typ == "*" || c.typ == "application") && (c.sub == "*" || c.sub == "vnd.google.protobuf") &&
		c.proto == "io.prometheus.client.MetricFamily" && c.encoding == formats[f].encoding
}

// clauses sorts the clauses of an Accept header with goautoneg's order.
type clauses []clause

// Len implements sort.Interface.
func (cs clauses) Len() int { return len(cs) }

// Swap implements sort.Interface.
func (cs clauses) Swap(i, j int) { cs[i], cs[j] = cs[j], cs[i] }

// Less puts i first when its quality is higher, or when its type, or its
// subtype, is not "*" and j's is, whatever their qualities: goautoneg's
// order, which is not a strict weak order.
func (cs clauses) Less(i, j int) bool {
	a, b := &cs[i], &cs[j]
	return a.q > b.q || a.typ != "*" && b.typ == "*" || a.sub != "*" && b.sub == "*"
}

// parseAccept parses an Accept header into its clauses, in the order
// goautoneg.ParseAccept returned them. The header is split at every comma
// and every clause at every semicolon, quoted strings or not; spaces (not
// tabs) around the type, the subtype, a parameter name and a parameter
// value are dropped, but not those around q's value. A clause without a
// subtype is dropped unless its type is "*", and so is one with a third part
// after a second slash; a parameter without "=" or a value, or with a second
// "=" followed by more, is dropped; the last of a repeated parameter wins;
// q is parsed as a 32-bit float and takes what strconv.ParseFloat returns
// even on an error (0, or an infinity out of range).
//
// Concurrency: pure; safe from any goroutine.
// Why sort.Sort and not slices.SortFunc: Less is not a strict weak order, so
// the result depends on the algorithm, and goautoneg sorted with sort.Sort.
//
// Time: O(a·log a) | Space: O(a), where a is the length of header.
func parseAccept(header string) clauses {
	var cs clauses
	for rest := header; rest != ""; {
		var part string
		part, rest, _ = strings.Cut(rest, ",")
		mediaRange, params, _ := strings.Cut(strings.Trim(part, " "), ";")
		typ, sub, _ := strings.Cut(mediaRange, "/")
		c := clause{typ: strings.Trim(typ, " "), q: 1}
		if sub == "" {
			if c.typ != "*" {
				continue
			}
			c.sub = "*"
		} else {
			first, extra, _ := strings.Cut(sub, "/")
			if extra != "" {
				continue
			}
			c.sub = strings.Trim(first, " ")
		}
		for params != "" {
			var param string
			param, params, _ = strings.Cut(params, ";")
			key, value, _ := strings.Cut(param, "=")
			if value == "" {
				continue
			}
			value, extra, _ := strings.Cut(value, "=")
			if extra != "" {
				continue
			}
			switch strings.Trim(key, " ") {
			case "q":
				c.q, _ = strconv.ParseFloat(value, 32)
			case "version":
				c.version = strings.Trim(value, " ")
			case "proto":
				c.proto = strings.Trim(value, " ")
			case "encoding":
				c.encoding = strings.Trim(value, " ")
			case "escaping":
				c.escaping = strings.Trim(value, " ")
			}
		}
		cs = append(cs, c)
	}
	sort.Sort(cs)
	return cs
}

// acceptsGzip reports whether a scrape with these Accept-Encoding header
// lines is answered with gzip. promhttp offered identity, then gzip, and
// httputil.NegotiateContentEncoding (golang/gddo) chose the offer of the
// highest quality among the codings that name it or "*", identity on a tie,
// and no compression when the best quality is 0. A line is read from its
// start: each coding is a run of token characters and slashes, optionally
// followed by ";q=" and a quality, then a comma and the next coding; the
// first thing that does not fit drops the rest of the line, the coding it
// is in included.
//
// Concurrency: pure; safe from any goroutine.
//
// Time: O(n) | Space: O(1), where n is the total length of the lines.
func acceptsGzip(lines []string) bool {
	identity, gz := -1.0, -1.0
	for _, s := range lines {
		for {
			i := 0
			for i < len(s) && (s[i] == '/' || s[i] > ' ' && s[i] < 0x7f && !strings.ContainsRune(`"(),/:;<=>?@[]\{}`, rune(s[i]))) {
				i++
			}
			coding, rest := s[:i], skipSpace(s[i:])
			if coding == "" {
				break
			}
			q := 1.0
			if strings.HasPrefix(rest, ";") {
				rest = skipSpace(rest[1:])
				if !strings.HasPrefix(rest, "q=") {
					break
				}
				if q, rest = quality(rest[2:]); q < 0 {
					break
				}
			}
			if coding == "*" || coding == "identity" {
				identity = max(identity, q)
			}
			if coding == "*" || coding == "gzip" {
				gz = max(gz, q)
			}
			rest = skipSpace(rest)
			if !strings.HasPrefix(rest, ",") {
				break
			}
			s = skipSpace(rest[1:])
		}
	}
	return gz > identity && gz != 0
}

// skipSpace drops the spaces, tabs, carriage returns and line feeds at the
// start of s.
//
// Time: O(n) | Space: O(1), where n is len(s).
func skipSpace(s string) string {
	return strings.TrimLeft(s, " \t\r\n")
}

// quality parses the quality at the start of s, as gddo's expectQuality
// did: a 0 or a 1, optionally followed by a dot and decimal digits, which
// are summed in an int that may overflow, as they were. It returns -1 and ""
// when s starts with anything else, and otherwise the quality and the rest
// of s.
//
// Time: O(n) | Space: O(1), where n is the number of digits.
func quality(s string) (float64, string) {
	if s == "" || s[0] != '0' && s[0] != '1' {
		return -1, ""
	}
	q, s := float64(s[0]-'0'), s[1:]
	if !strings.HasPrefix(s, ".") {
		return q, s
	}
	s = s[1:]
	i, n, d := 0, 0, 1
	for ; i < len(s) && '0' <= s[i] && s[i] <= '9'; i++ {
		n = n*10 + int(s[i]-'0')
		d *= 10
	}
	return q + float64(n)/float64(d), s[i:]
}

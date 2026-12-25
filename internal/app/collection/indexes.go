package collection

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// ParseIndexSpecs accepts either a comma-separated list of single-column
// index fields (legacy) or a JSON array. The JSON form may contain bare
// strings (treated as single-column indexes named after the field) or
// objects with {name, fields[], unique?}. It is the parser of the
// `--indexes` flag.
//
// Guarantees: blank text gives nil; text that starts with "[" once trimmed
// is decoded by DecodeIndexesJSON; any other text is split at its commas,
// each part trimmed and blank ones dropped, into single-field specs named
// after their field, an empty (not nil) list when every part is blank.
// Nothing is normalized beyond that: NormalizeIndexSpecs does it. A JSON
// object that is not wrapped in an array does not start with "[", so it is
// cut at its commas like the legacy form instead of being refused.
// Errors: those of DecodeIndexesJSON; the legacy form never fails.
// Concurrency: pure; safe from any goroutine.
//
// Time: O(n) | Space: O(n), where n is len(value).
func ParseIndexSpecs(value string) ([]domain.IndexSpec, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil, nil
	}
	if value[0] == '[' {
		return DecodeIndexesJSON([]byte(value))
	}
	parts := strings.Split(value, ",")
	specs := make([]domain.IndexSpec, 0, len(parts))
	for _, part := range parts {
		if field := strings.TrimSpace(part); field != "" {
			specs = append(specs, domain.IndexSpec{Name: field, Fields: []string{field}})
		}
	}
	return specs, nil
}

// DecodeIndexesJSON parses a JSON array of index specs. Each element may
// be a bare string (single-column index named after the field) or an
// object with {name, fields[], unique?}. Besides ParseIndexSpecs, the git
// adapter reads the indexes.json of a collection with it.
//
// Guarantees: a non-nil list, in the order of the array (empty for [] and
// null); a string is trimmed, an object is taken as it is (unknown keys
// ignored, nothing trimmed or checked), and a null element is the zero spec,
// which NormalizeIndexSpecs refuses.
// Errors: "decode indexes: <cause>" when data is neither a JSON array nor
// null; "index[<i>]: <cause>" for the first element, at position i, that is
// a blank string or does not decode into an IndexSpec.
// Concurrency: pure; safe from any goroutine.
//
// Time: O(n) | Space: O(n), where n is len(data).
func DecodeIndexesJSON(data []byte) ([]domain.IndexSpec, error) {
	var raw []json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("decode indexes: %w", err)
	}
	specs := make([]domain.IndexSpec, 0, len(raw))
	for i, item := range raw {
		spec, err := decodeIndexItem(item)
		if err != nil {
			return nil, fmt.Errorf("index[%d]: %w", i, err)
		}
		specs = append(specs, spec)
	}
	return specs, nil
}

// decodeIndexItem decodes one element of the JSON array of
// DecodeIndexesJSON: a string is a single-field spec named after its field,
// trimmed; anything else must decode into an IndexSpec.
//
// Errors: "empty entry" for blank input, which an element of a decoded
// array never is; "empty field" for a blank string; the JSON decoder's error
// as it is for anything else that does not decode.
// Concurrency: pure; safe from any goroutine.
//
// Time: O(n) | Space: O(n), where n is len(item).
func decodeIndexItem(item json.RawMessage) (domain.IndexSpec, error) {
	trimmed := strings.TrimSpace(string(item))
	if trimmed == "" {
		return domain.IndexSpec{}, errors.New("empty entry")
	}
	if trimmed[0] == '"' {
		var field string
		if err := json.Unmarshal(item, &field); err != nil {
			return domain.IndexSpec{}, err
		}
		if field = strings.TrimSpace(field); field == "" {
			return domain.IndexSpec{}, errors.New("empty field")
		}
		return domain.IndexSpec{Name: field, Fields: []string{field}}, nil
	}
	var spec domain.IndexSpec
	if err := json.Unmarshal(item, &spec); err != nil {
		return domain.IndexSpec{}, err
	}
	return spec, nil
}

// NormalizeIndexSpecs trims fields, derives names when omitted, dedups by
// name, validates each spec, and returns the result sorted by name. It is
// safe to call with nil/empty input.
//
// Guarantees: a non-nil list (empty for no specs), sorted by name in byte
// order, without two specs of one name: of those the first wins and the
// others are dropped without a word, also when the names only meet once
// derived. Each spec is normalized by normalizeIndexSpec. The input is not
// changed.
// Errors: "index[<i>]: at least one field is required" for the first spec,
// at position i of the input, without a non-blank field; it is checked
// before a spec is dropped as a duplicate.
// Concurrency: pure; safe from any goroutine.
//
// Time: O(f + x·log x) | Space: O(f), where x is len(specs) and f the total
// number of their fields.
func NormalizeIndexSpecs(specs []domain.IndexSpec) ([]domain.IndexSpec, error) {
	seen := make(map[string]struct{}, len(specs))
	out := make([]domain.IndexSpec, 0, len(specs))
	for i, raw := range specs {
		spec, err := normalizeIndexSpec(raw)
		if err != nil {
			return nil, fmt.Errorf("index[%d]: %w", i, err)
		}
		if _, dup := seen[spec.Name]; dup {
			continue
		}
		seen[spec.Name] = struct{}{}
		out = append(out, spec)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// normalizeIndexSpec returns spec with its fields trimmed and the blank ones
// dropped (repeats stay), its name trimmed or, when blank, the fields joined
// with "_", and its Unique flag. Names and fields are not checked further.
//
// Errors: "at least one field is required" when no field is left.
// Concurrency: pure; safe from any goroutine.
//
// Time: O(f) | Space: O(f), where f is the size of the spec's fields.
func normalizeIndexSpec(spec domain.IndexSpec) (domain.IndexSpec, error) {
	fields := make([]string, 0, len(spec.Fields))
	for _, f := range spec.Fields {
		if f = strings.TrimSpace(f); f != "" {
			fields = append(fields, f)
		}
	}
	if len(fields) == 0 {
		return domain.IndexSpec{}, errors.New("at least one field is required")
	}
	name := strings.TrimSpace(spec.Name)
	if name == "" {
		name = strings.Join(fields, "_")
	}
	return domain.IndexSpec{Name: name, Fields: fields, Unique: spec.Unique}, nil
}

package jsonschema

import (
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
)

var drafts = []*Draft{Draft4, Draft6, Draft7, Draft2019, Draft2020}

// TestMain checks, before any test compiles a schema, that linking the
// package compiled no metaschema: that is why LedgerDB carries this copy
// (README.md).
func TestMain(m *testing.M) {
	for _, d := range drafts {
		if d.meta != nil {
			fmt.Fprintf(os.Stderr, "the %v metaschema was compiled before the first Compile\n", d)
			os.Exit(1)
		}
	}
	os.Exit(m.Run())
}

// TestFirstCompilesRunConcurrently compiles schemas of every draft from many
// goroutines at once, the first compiles of the process. Run it with -race.
func TestFirstCompilesRunConcurrently(t *testing.T) {
	schemas := []string{
		`{"$schema": "http://json-schema.org/draft-04/schema#", "type": "object", "required": ["id"]}`,
		`{"$schema": "http://json-schema.org/draft-06/schema#", "type": "object", "required": ["id"]}`,
		`{"$schema": "http://json-schema.org/draft-07/schema#", "type": "object", "required": ["id"]}`,
		`{"$schema": "https://json-schema.org/draft/2019-09/schema", "type": "object", "required": ["id"]}`,
		`{"$schema": "https://json-schema.org/draft/2020-12/schema", "type": "object", "required": ["id"]}`,
		`{"type": "object", "required": ["id"]}`,
	}
	var wg sync.WaitGroup
	errs := make(chan error, 4*len(schemas))
	for i := range 4 {
		for j, schema := range schemas {
			wg.Add(1)
			go func() {
				defer wg.Done()
				url := fmt.Sprintf("schema-%d-%d.json", i, j)
				c := NewCompiler()
				if err := c.AddResource(url, strings.NewReader(schema)); err != nil {
					errs <- err
					return
				}
				compiled, err := c.Compile(url)
				if err != nil {
					errs <- err
					return
				}
				if err := compiled.Validate(map[string]any{"id": "a"}); err != nil {
					errs <- fmt.Errorf("%s: valid document rejected: %v", url, err)
				}
				if err := compiled.Validate(map[string]any{}); err == nil {
					errs <- fmt.Errorf("%s: document without id accepted", url)
				}
			}()
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	for _, d := range drafts {
		if d.meta == nil {
			t.Errorf("the %v metaschema is still not compiled", d)
		}
	}
}

// TestSchemasAreCheckedAgainstTheirMetaschema makes sure the lazily compiled
// metaschemas still reject invalid schemas.
func TestSchemasAreCheckedAgainstTheirMetaschema(t *testing.T) {
	for _, schema := range []string{
		`{"type": 12}`,
		`{"$schema": "http://json-schema.org/draft-04/schema#", "required": "id"}`,
		`{"$schema": "http://json-schema.org/draft-07/schema#", "minLength": -1}`,
	} {
		c := NewCompiler()
		if err := c.AddResource("schema.json", strings.NewReader(schema)); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Compile("schema.json"); err == nil {
			t.Errorf("invalid schema %s compiled", schema)
		}
	}
}

// TestEnumMessageKeepsPercentSigns covers the one change to schema.go.
func TestEnumMessageKeepsPercentSigns(t *testing.T) {
	c := NewCompiler()
	if err := c.AddResource("schema.json", strings.NewReader(`{"enum": ["50%", "100%"]}`)); err != nil {
		t.Fatal(err)
	}
	compiled, err := c.Compile("schema.json")
	if err != nil {
		t.Fatal(err)
	}
	err = compiled.Validate("75%")
	if err == nil {
		t.Fatal("value outside the enum accepted")
	}
	if msg := fmt.Sprintf("%#v", err); !strings.Contains(msg, `"50%"`) || strings.Contains(msg, "%!") {
		t.Errorf("enum message = %s", msg)
	}
}

# jsonschema (third-party copy)

This is a copy of
[github.com/santhosh-tekuri/jsonschema/v5](https://github.com/santhosh-tekuri/jsonschema)
v5.3.1 (commit `16bce71`), the JSON Schema validator behind `collection apply`
and `enforce_schema`. It is distributed under its own Apache License 2.0; see
`LICENSE` in this directory.

## Why a copy

The upstream package compiles the metaschemas of five drafts in `init`. That
costs about 1.2 ms and 1 MB of allocations at the start of every process that
links it, whether or not the process compiles a schema. Most clients run the
CLI once per operation, and this was the largest single cost of starting it.

Version 5 is no longer developed, so the copy misses no updates. Upstream
moved to v6, whose `init` compiles even more.

## Changes from upstream

- `draft.go` and `compiler.go`: the draft metaschemas compile on the first
  `Compile`, under a `sync.Once`, instead of in `init`.
- `schema.go`: the `enum` error message is passed to its formatter as an
  argument instead of as the format string, so an enum value containing `%`
  no longer garbles the message. `go vet` rejects the original.
- The test files, the JSON-Schema-Test-Suite and the `httploader` package are
  not copied. `lazy_test.go` is LedgerDB's own test.

## Checking the copy against upstream's tests

The copy passed upstream's full test suite when it was taken: 8,637 cases,
including the JSON-Schema-Test-Suite, with `-race`. To run that suite again:

```sh
git clone --branch v5.3.1 --recurse-submodules \
  https://github.com/santhosh-tekuri/jsonschema /tmp/jsonschema-v5
cp internal/thirdparty/jsonschema/*.go /tmp/jsonschema-v5/
rm /tmp/jsonschema-v5/lazy_test.go
(cd /tmp/jsonschema-v5 && go test -race ./...)
```

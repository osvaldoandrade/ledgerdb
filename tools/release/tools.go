//go:build tools

// Package tools pins the programs that release.yml builds from this module:
// the import makes each one a direct requirement, which Dependabot updates.
// release.yml builds them with `go build`; nothing compiles this file.
package tools

import (
	// cyclonedx-gomod writes the CycloneDX SBOM of each release binary.
	_ "github.com/CycloneDX/cyclonedx-gomod/cmd/cyclonedx-gomod"
)

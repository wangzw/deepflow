package pipeline

import (
	"github.com/vislake/speed/pkg/changelog"
	"github.com/vislake/speed/pkg/core"
)

// StreamName is the change log stream that holds the ledger's changes.
const StreamName = "ledger.changes"

// Stream returns the declaration of StreamName for the module's Resources. Its
// retention is 0: no entry is ever removed.
func Stream() changelog.Stream {
	return changelog.Stream{Name: StreamName}
}

// Requires returns the capabilities the pipeline takes from the assembly, for
// the module's Requires: changelog.Log and changelog.KeyReader, both required.
func Requires() []core.Requirement {
	return []core.Requirement{
		{Token: (*changelog.Log)(nil)},
		{Token: (*changelog.KeyReader)(nil)},
	}
}

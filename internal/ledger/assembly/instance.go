// Package assembly composes the ledger's parts into one instance and describes
// the ledger as a module of the service.
package assembly

import (
	"fmt"
	"strings"

	"github.com/vislake/speed/pkg/changelog"
	"github.com/vislake/speed/pkg/clock"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/internal/adapters"
	"github.com/wangzw/deepflow/internal/ledger/internal/pipeline"
	"github.com/wangzw/deepflow/internal/ledger/internal/reads"
	"github.com/wangzw/deepflow/internal/ledger/internal/store"
	"github.com/wangzw/deepflow/internal/ledger/model"
	"github.com/wangzw/deepflow/internal/ledger/ops/decisions"
	"github.com/wangzw/deepflow/internal/ledger/ops/items"
	"github.com/wangzw/deepflow/internal/ledger/ops/records"
)

// Config holds what Assemble composes the ledger from. Every part is required.
type Config struct {
	// DB is the service's database handle, outside any transaction.
	DB *gorm.DB
	// Projects answers which projects are registered.
	Projects model.Projects
	// Clock gives the time of each write.
	Clock clock.Clock
	// Log and Keys are the change log the ledger's changes go to.
	Log  changelog.Log
	Keys changelog.KeyReader
}

type (
	itemsWriter     = items.Writer
	recordsWriter   = records.Writer
	decisionsWriter = decisions.Writer
	queries         = reads.Reader
	changeLog       = pipeline.ChangeLog
)

// Instance is the ledger: the writers of items, records, decisions and the
// reads over one store, one write pipeline and one change sequence.
type Instance struct {
	*itemsWriter
	*recordsWriter
	*decisionsWriter
	*queries
	*changeLog
}

var (
	_ ledger.Ledger        = (*Instance)(nil)
	_ ledger.SessionWriter = (*Instance)(nil)
)

// Assemble composes the ledger over c. It reads no registry. A missing part is
// an error naming each one missing.
func Assemble(c Config) (*Instance, error) {
	var missing []string
	for _, part := range []struct {
		name   string
		absent bool
	}{
		{"DB", c.DB == nil},
		{"Projects", c.Projects == nil},
		{"Clock", c.Clock == nil},
		{"Log", c.Log == nil},
		{"Keys", c.Keys == nil},
	} {
		if part.absent {
			missing = append(missing, part.name)
		}
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("assembly: Assemble needs %s", strings.Join(missing, ", "))
	}
	st, err := store.New(store.Config{DB: c.DB})
	if err != nil {
		return nil, err
	}
	seq := changeseq.New()
	cfg := pipeline.Config{
		DB: c.DB, Store: st, Derivation: adapters.Derivation{}, IDs: store.IDs{},
		Projects: c.Projects, Clock: c.Clock, Log: c.Log, Keys: c.Keys, Seq: seq,
	}
	runner, err := pipeline.New(cfg)
	if err != nil {
		return nil, err
	}
	changes, err := pipeline.NewChangeLog(cfg)
	if err != nil {
		return nil, err
	}
	rules := adapters.Rules{}
	iw, err := items.New(items.Config{Runner: runner, Derivation: rules, Cycles: rules})
	if err != nil {
		return nil, err
	}
	rw, err := records.New(records.Config{Runner: runner, Derivation: rules, Cycles: rules})
	if err != nil {
		return nil, err
	}
	dw, err := decisions.New(decisions.Config{Runner: runner})
	if err != nil {
		return nil, err
	}
	r, err := reads.New(reads.Config{DB: c.DB, Store: st, Lookup: st})
	if err != nil {
		return nil, err
	}
	return &Instance{itemsWriter: iw, recordsWriter: rw, decisionsWriter: dw, queries: r, changeLog: changes}, nil
}

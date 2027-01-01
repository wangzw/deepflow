package line

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/flow"
)

// Entry, Sources and the functions below give the external tests the
// package's readers.
type (
	Entry   = entry
	Sources = sources
)

var (
	ProjectSources = projectSources
	ServiceSources = serviceSources
	ReadPositions  = readPositions
	StoredPosition = storedPosition
	AgentPosition  = agentPosition
	AgentSeq       = agentSeq
)

func (s *sources) Next(ctx context.Context, tx *gorm.DB, positions map[flow.InputSource]int64) (Entry, bool, error) {
	return s.next(ctx, tx, positions)
}

func (s *sources) At(ctx context.Context, tx *gorm.DB, src flow.InputSource, position int64) (Entry, bool, error) {
	return s.at(ctx, tx, src, position)
}

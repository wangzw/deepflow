package line

import (
	"context"
	"fmt"
	"math"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// readPositions returns how far the line of project, the service line when
// project is empty, has read each source, in tx or without a transaction
// when tx is nil; a source without a stored position is at 0.
func readPositions(ctx context.Context, tx *gorm.DB, st store.Processing, project ids.ProjectID) (map[flow.InputSource]int64, error) {
	rows, err := st.Positions(ctx, tx, []ids.ProjectID{project})
	if err != nil {
		return nil, err
	}
	out := make(map[flow.InputSource]int64, len(rows))
	for _, r := range rows {
		out[flow.InputSource(r.Source)] = r.Position
	}
	return out, nil
}

// storedPosition returns the stored position of project's line once it has
// read e, updated at at.
func storedPosition(project ids.ProjectID, e entry, at time.Time) store.Position {
	return store.Position{Project: project, Source: string(e.Source), Position: e.Position, UpdatedAt: at}
}

// agentPosition returns agent's sequence number seq as a stored position. A
// number past the largest int64 is core.ErrInvalid.
func agentPosition(seq uint64) (int64, error) {
	if seq > math.MaxInt64 {
		return 0, fmt.Errorf("%w: agent change %d is past the largest position", core.ErrInvalid, seq)
	}
	return int64(seq), nil
}

// agentSeq returns a stored position as agent's sequence number. A negative
// position is core.ErrInvalid.
func agentSeq(position int64) (uint64, error) {
	if position < 0 {
		return 0, fmt.Errorf("%w: agent position %d is negative", core.ErrInvalid, position)
	}
	return uint64(position), nil
}

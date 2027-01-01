package store

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// RunState returns what the runner needs to follow one run. Error:
// agent.ErrUnknownRun.
func (s *Store) RunState(ctx context.Context, run ids.RunID) (port.RunState, error) {
	var out port.RunState
	err := dbtx.ReadOnly(ctx, s.handle, nil, func(tx *gorm.DB) error {
		var rows []RunRow
		if err := tx.Where("id = ?", string(run)).Limit(1).Find(&rows).Error; err != nil {
			return err
		}
		if len(rows) == 0 {
			return unknown(agent.ErrUnknownRun, string(run))
		}
		states, err := s.runStates(ctx, tx, rows)
		if err != nil {
			return err
		}
		out = states[0]
		return nil
	})
	return out, err
}

// OpenRuns returns the runs without an outcome in the context's tenant, in
// start order.
func (s *Store) OpenRuns(ctx context.Context) ([]port.RunState, error) {
	var out []port.RunState
	err := dbtx.ReadOnly(ctx, s.handle, nil, func(tx *gorm.DB) error {
		var rows []RunRow
		if err := tx.Where("outcome_kind IS NULL").Find(&rows).Error; err != nil {
			return err
		}
		sortRuns(rows)
		var err error
		out, err = s.runStates(ctx, tx, rows)
		return err
	})
	return out, err
}

// runStates builds the runner's view of rows, which are in the context's
// tenant.
func (s *Store) runStates(ctx context.Context, tx *gorm.DB, rows []RunRow) ([]port.RunState, error) {
	records, sessions, err := s.runRecords(ctx, tx, rows)
	if err != nil {
		return nil, err
	}
	sessionRows := make([]SessionRow, 0, len(sessions))
	for _, r := range sessions {
		sessionRows = append(sessionRows, r)
	}
	sessionRecs, err := sessionRecords(tx, sessionRows)
	if err != nil {
		return nil, err
	}
	bySession := make(map[ids.SessionID]agent.SessionRecord, len(sessionRecs))
	for _, r := range sessionRecs {
		bySession[r.ID] = r
	}
	runIDs := make([]ids.RunID, len(rows))
	for i, r := range rows {
		runIDs[i] = r.ID
	}
	messages := make(map[ids.RunID][]port.MessageState)
	err = chunked(runIDs, func(part []ids.RunID) error {
		var found []InputMessageRow
		if ferr := tx.Where("run_id IN ?", texts(part)).Order("run_id, seq").Find(&found).Error; ferr != nil {
			return ferr
		}
		for _, f := range found {
			messages[f.RunID] = append(messages[f.RunID], f.state())
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	out := make([]port.RunState, len(rows))
	for i, r := range rows {
		ss := sessions[r.SessionID]
		out[i] = port.RunState{
			Run: records[i], Session: bySession[r.SessionID], BriefVersion: ss.BriefVersion,
			Message: r.Message, CommandLine: r.CommandLine, Messages: messages[r.ID], FreshTranscript: r.FreshTranscript,
			EndedArchitect: r.EndedArchitect,
		}
		if ss.Launch != nil {
			out[i].Launch = *ss.Launch
		}
	}
	return out, nil
}

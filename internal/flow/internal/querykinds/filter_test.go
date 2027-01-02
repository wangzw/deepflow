package querykinds_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/flow/internal/querykinds"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// TestFilterConditions checks the condition of each kind of filter:
// identifiers and texts, one or several and an empty array selecting
// nothing, booleans on a column and on whether a column is set, and time
// bounds; conditions together all hold.
func TestFilterConditions(t *testing.T) {
	f := newFixture(t)
	at := func(h int) time.Time { return t0.Add(time.Duration(h) * time.Hour) }
	prepared := at(0)
	for _, w := range []store.Worktree{
		{Project: "p1", Unit: "u1", Ready: true, StartSource: "target", UpdatedAt: at(1)},
		{Project: "p1", Unit: "u2", Ready: false, StartSource: "unit", PreparedAt: &prepared, UpdatedAt: at(2)},
		{Project: "p1", Unit: "u3", Ready: true, StartSource: "unit", PreparedAt: &prepared, UpdatedAt: at(3)},
		{Project: "p1", Unit: "u4", Ready: false, StartSource: "target", UpdatedAt: at(4)},
	} {
		f.write(t, f.ctxA, func(ctx context.Context, tx *gorm.DB) error {
			return f.store.PutWorktree(ctx, tx, w)
		})
	}
	f.write(t, f.ctxB, func(ctx context.Context, tx *gorm.DB) error {
		return f.store.PutWorktree(ctx, tx, store.Worktree{
			Project: "p1", Unit: "u5", Ready: true, StartSource: "target", UpdatedAt: at(2),
		})
	})

	for name, c := range map[string]struct {
		filter map[string]any
		want   []string
	}{
		"absent":           {nil, []string{"u1", "u2", "u3", "u4"}},
		"one id":           {map[string]any{"unit": "u3"}, []string{"u3"}},
		"id list":          {map[string]any{"unit": []any{"u4", "u1"}}, []string{"u1", "u4"}},
		"empty id list":    {map[string]any{"unit": []any{}}, []string{}},
		"other tenant":     {map[string]any{"unit": "u5"}, []string{}},
		"one text":         {map[string]any{"start_source": "unit"}, []string{"u2", "u3"}},
		"text list":        {map[string]any{"start_source": []any{"unit", "target"}}, []string{"u1", "u2", "u3", "u4"}},
		"empty text list":  {map[string]any{"start_source": []any{}}, []string{}},
		"boolean true":     {map[string]any{"ready": true}, []string{"u1", "u3"}},
		"boolean false":    {map[string]any{"ready": false}, []string{"u2", "u4"}},
		"set true":         {map[string]any{"prepared": true}, []string{"u2", "u3"}},
		"set false":        {map[string]any{"prepared": false}, []string{"u1", "u4"}},
		"unset true":       {map[string]any{"unprepared": true}, []string{"u1", "u4"}},
		"unset false":      {map[string]any{"unprepared": false}, []string{"u2", "u3"}},
		"since inclusive":  {map[string]any{"updated_since": "2027-01-01T02:00:00Z"}, []string{"u2", "u3", "u4"}},
		"before exclusive": {map[string]any{"updated_before": "2027-01-01T02:00:00Z"}, []string{"u1"}},
		"time range": {
			map[string]any{"updated_since": "2027-01-01T02:00:00Z", "updated_before": "2027-01-01T04:00:00Z"},
			[]string{"u2", "u3"},
		},
		"time offset": {map[string]any{"updated_since": "2027-01-01T11:00:00+08:00"}, []string{"u3", "u4"}},
		"together":    {map[string]any{"ready": true, "start_source": "unit", "prepared": true}, []string{"u3"}},
	} {
		page, err := f.list(t, f.ctxA, querykinds.WorktreeTestKind, querykind.ListRequest{Filter: c.filter, Limit: 10})
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if got := summaryIDs(page); !slices.Equal(got, c.want) || page.Total != len(c.want) {
			t.Errorf("%s: got %v (total %d), want %v", name, got, page.Total, c.want)
		}
	}
}

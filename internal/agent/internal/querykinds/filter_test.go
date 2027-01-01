package querykinds

import (
	"errors"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/internal/store"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
)

func TestFilterConditions(t *testing.T) {
	f := newFixture(t)
	session := newSession(agent.KindArchitect, "p1", "", t0)
	f.put(t, f.ctxA, session)
	f.put(t, f.ctxB, newSession(agent.KindArchitect, "p1", "", t0))
	var runs [4]*store.RunRow
	for i := range runs {
		runs[i] = newRun(session.ID, t0.Add(time.Duration(i)*time.Hour))
		runs[i].Interrupted = i%2 == 1
		f.put(t, f.ctxA, runs[i])
	}
	var changes [3]*store.RunChangeRow
	for i := range changes {
		changes[i] = &store.RunChangeRow{
			Stream: agent.ProjectStream("p1"), Seq: uint64(i + 1), Kind: agent.ChangeSessionEnded, At: t0,
		}
		f.put(t, f.ctxA, changes[i])
	}
	runID := func(i int) string { return string(runs[i].ID) }

	runsOf := func(t *testing.T, apply func(q *gorm.DB) (*gorm.DB, error)) []string {
		t.Helper()
		var got []string
		f.read(t, f.ctxA, func(tx *gorm.DB) {
			q, err := apply(tx.Model(&store.RunRow{}))
			if err != nil {
				t.Fatal(err)
			}
			var rows []store.RunRow
			if err := q.Order("started_at").Find(&rows).Error; err != nil {
				t.Fatal(err)
			}
			for _, r := range rows {
				got = append(got, string(r.ID))
			}
		})
		return got
	}
	in := func(filter map[string]any) func(*gorm.DB) (*gorm.DB, error) {
		return func(q *gorm.DB) (*gorm.DB, error) { return whereIn(q, filter, "run", "id"), nil }
	}

	cases := []struct {
		name  string
		apply func(*gorm.DB) (*gorm.DB, error)
		want  []string
	}{
		{"one id", in(map[string]any{"run": runID(2)}), []string{runID(2)}},
		{"id list", in(map[string]any{"run": []any{runID(3), runID(0)}}), []string{runID(0), runID(3)}},
		{"empty list", in(map[string]any{"run": []any{}}), nil},
		{"absent key", in(nil), []string{runID(0), runID(1), runID(2), runID(3)}},
		{"bool true", func(q *gorm.DB) (*gorm.DB, error) {
			return whereBool(q, map[string]any{"interrupted": true}, "interrupted", "interrupted"), nil
		}, []string{runID(1), runID(3)}},
		{"bool false", func(q *gorm.DB) (*gorm.DB, error) {
			return whereBool(q, map[string]any{"interrupted": false}, "interrupted", "interrupted"), nil
		}, []string{runID(0), runID(2)}},
		{"time range half open", func(q *gorm.DB) (*gorm.DB, error) {
			flt := map[string]any{"from": "2027-01-01T01:00:00Z", "to": "2027-01-01T03:00:00Z"}
			return whereTimeRange(q, flt, "from", "to", "started_at")
		}, []string{runID(1), runID(2)}},
		{"time range zone", func(q *gorm.DB) (*gorm.DB, error) {
			flt := map[string]any{"from": "2027-01-01T09:00:00+08:00"}
			return whereTimeRange(q, flt, "from", "to", "started_at")
		}, []string{runID(1), runID(2), runID(3)}},
		{"time range to only", func(q *gorm.DB) (*gorm.DB, error) {
			return whereTimeRange(q, map[string]any{"to": "2027-01-01T01:00:00Z"}, "from", "to", "started_at")
		}, []string{runID(0)}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := runsOf(t, c.apply); !slices.Equal(got, c.want) {
				t.Errorf("got %v want %v", got, c.want)
			}
		})
	}

	t.Run("after", func(t *testing.T) {
		f.read(t, f.ctxA, func(tx *gorm.DB) {
			var rows []store.RunChangeRow
			q := whereAfter(tx.Model(&store.RunChangeRow{}), map[string]any{"after": float64(1)}, "after", "seq")
			if err := q.Order("seq").Find(&rows).Error; err != nil {
				t.Fatal(err)
			}
			if len(rows) != 2 || rows[0].Seq != 2 || rows[1].Seq != 3 {
				t.Errorf("got %+v", rows)
			}
		})
	})

	t.Run("bad time", func(t *testing.T) {
		f.read(t, f.ctxA, func(tx *gorm.DB) {
			_, err := whereTimeRange(tx, map[string]any{"from": "yesterday"}, "from", "to", "started_at")
			if !errors.Is(err, querykind.ErrInvalidFilter) {
				t.Errorf("got %v", err)
			}
		})
	})

	t.Run("tenant", func(t *testing.T) {
		f.read(t, f.ctxB, func(tx *gorm.DB) {
			var n int64
			if err := whereIn(tx.Model(&store.RunRow{}), map[string]any{"run": runID(0)}, "run", "id").Count(&n).Error; err != nil {
				t.Fatal(err)
			}
			if n != 0 {
				t.Errorf("other tenant sees %d rows", n)
			}
		})
	})

	t.Run("values", func(t *testing.T) {
		at := time.Date(2027, 1, 1, 9, 0, 0, 5, time.FixedZone("x", 8*3600))
		if got := timeText(at); got != "2027-01-01T01:00:00.000000005Z" {
			t.Errorf("timeText = %q", got)
		}
		if optionalTimeText(nil) != nil || optionalTimeText(&at) != timeText(at) {
			t.Error("optionalTimeText")
		}
		o := ownerObject(agent.Owner{Project: ids.ProjectID("p"), Item: "i"})
		if len(o) != 2 || o["project"] != "p" || o["item"] != "i" {
			t.Errorf("owner = %v", o)
		}
	})
}

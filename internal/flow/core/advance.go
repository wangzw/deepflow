package core

import (
	"strconv"
	"strings"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// AdvanceKey returns the idempotency key of the n-th advancing action of kind
// recorded about object in project (design-flow "核心数据结构", row 动作记录).
// Keys of different arguments differ; for an advancing kind about an object of
// its kind each is a valid key of at most 232 bytes. It returns "", which
// Action.Validate refuses, for n below 1.
func AdvanceKey(kind ActionKind, project ids.ProjectID, object ObjectRef, n int) ids.IdempotencyKey {
	if n < 1 {
		return ""
	}
	return ids.IdempotencyKey(strings.Join([]string{
		string(kind), string(project), string(object.Kind), object.ID, strconv.Itoa(n),
	}, "/"))
}

// NextAdvanceKey returns the key of the next advancing action of kind about
// object: AdvanceKey with s's project and one more than the object's Advanced.
// It returns "" for a kind that does not advance and for an object s holds no
// count of, a requirement among them.
func (s *Snapshot) NextAdvanceKey(kind ActionKind, object ObjectRef) ids.IdempotencyKey {
	if !kind.Props().Advancing {
		return ""
	}
	var n *int
	switch object.Kind {
	case ObjectUnit:
		if u := s.Units[ids.ItemID(object.ID)]; u != nil {
			n = &u.Flow.Advanced
		}
	case ObjectTask:
		if t := s.Tasks[ids.ItemID(object.ID)]; t != nil {
			n = &t.Advanced
		}
	case ObjectReport:
		if r := s.Reports[ids.ReportID(object.ID)]; r != nil {
			n = &r.Advanced
		}
	case ObjectProject:
		if object.ID == "" {
			n = &s.ProjectView.Advanced
		}
	}
	if n == nil {
		return ""
	}
	return AdvanceKey(kind, s.Project, object, *n+1)
}

package store

import (
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/reconcile"
)

// The key names of the stall records that flow keeps for a run reconcile
// proposed as stalled.
const (
	nameRunSilent      = "run-silent"
	nameRunNotStopping = "run-not-stopping"
)

// stallSource returns the source of the anomaly of a stall record with key.
func stallSource(key reconcile.CauseKey) reconcile.Source {
	switch key.Name() {
	case nameRunSilent, nameRunNotStopping:
		return reconcile.SourceStalledRun
	default:
		return reconcile.SourceStallRecord
	}
}

// stallAnomaly returns the anomaly of a stall record. A record without
// affected objects affects its own object, since its own Since.
func stallAnomaly(f reconcile.StallFact) reconcile.Anomaly {
	affected := f.Affected
	if len(affected) == 0 {
		affected = []reconcile.Affected{{Object: f.Object, Since: f.Since}}
	}
	return reconcile.Anomaly{
		Key:           f.Key,
		Source:        stallSource(f.Key),
		StopsDispatch: f.StopsDispatch,
		Affected:      affected,
		Since:         f.Since,
	}
}

// merged is one anomaly being composed and the objects it already lists.
type merged struct {
	anomaly reconcile.Anomaly
	objects map[reconcile.Object]bool
}

func (m *merged) addAffected(list []reconcile.Affected) {
	for _, a := range list {
		if !m.objects[a.Object] {
			m.objects[a.Object] = true
			m.anomaly.Affected = append(m.anomaly.Affected, a)
		}
	}
}

// compose returns the anomalies of reconcile's findings and the engine's
// stall records, one per key, sorted by Since, then by key. Anomalies with
// one key merge: their affected objects are united by object, the first entry
// of an object kept and the findings' entries first; the earliest Since, and
// StopsDispatch when any of them stops dispatch; the source is the engine's
// when a stall record has the key. No result carries Known.
func compose(found []reconcile.Anomaly, stalls []reconcile.StallFact) []reconcile.Anomaly {
	var list []*merged
	byKey := make(map[reconcile.CauseKey]*merged)
	add := func(a reconcile.Anomaly, engine bool) {
		m, ok := byKey[a.Key]
		if !ok {
			m = &merged{
				anomaly: reconcile.Anomaly{Key: a.Key, Source: a.Source, StopsDispatch: a.StopsDispatch, Since: a.Since},
				objects: make(map[reconcile.Object]bool),
			}
			byKey[a.Key] = m
			list = append(list, m)
		} else {
			if a.Since.Before(m.anomaly.Since) {
				m.anomaly.Since = a.Since
			}
			m.anomaly.StopsDispatch = m.anomaly.StopsDispatch || a.StopsDispatch
			if engine {
				m.anomaly.Source = a.Source
			}
		}
		m.addAffected(a.Affected)
	}
	for _, a := range found {
		add(a, false)
	}
	for _, f := range stalls {
		add(stallAnomaly(f), true)
	}
	out := make([]reconcile.Anomaly, len(list))
	for i, m := range list {
		out[i] = m.anomaly
	}
	slices.SortFunc(out, func(a, b reconcile.Anomaly) int {
		if c := a.Since.Compare(b.Since); c != 0 {
			return c
		}
		return strings.Compare(string(a.Key), string(b.Key))
	})
	return out
}

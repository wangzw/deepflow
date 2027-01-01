package reconcile

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// unprocessedDouble implements the Unprocessed method of the three sources.
// The root package's tests cannot use reconciletest, which imports it.
type unprocessedDouble struct {
	objects   []Object
	err       error
	positions []Positions
}

func (d *unprocessedDouble) Unprocessed(_ context.Context, _ *gorm.DB, p Positions) ([]Object, error) {
	d.positions = append(d.positions, p)
	return d.objects, d.err
}

type ledgerDouble struct {
	LedgerSource
	*unprocessedDouble
}

func (d ledgerDouble) Unprocessed(ctx context.Context, tx *gorm.DB, p Positions) ([]Object, error) {
	return d.unprocessedDouble.Unprocessed(ctx, tx, p)
}

type agentDouble struct {
	AgentSource
	*unprocessedDouble
}

func (d agentDouble) Unprocessed(ctx context.Context, tx *gorm.DB, p Positions) ([]Object, error) {
	return d.unprocessedDouble.Unprocessed(ctx, tx, p)
}

type trainDouble struct {
	TrainSource
	*unprocessedDouble
}

func (d trainDouble) Unprocessed(ctx context.Context, tx *gorm.DB, p Positions) ([]Object, error) {
	return d.unprocessedDouble.Unprocessed(ctx, tx, p)
}

func runUnprocessed(l, a, t *unprocessedDouble, pos ProcessingPositions) (map[ids.ProjectID][]Object, error) {
	return collectUnprocessed(context.Background(), nil, pos,
		ledgerDouble{unprocessedDouble: l}, agentDouble{unprocessedDouble: a}, trainDouble{unprocessedDouble: t})
}

func TestCollectUnprocessedByProject(t *testing.T) {
	item := func(p, id string) Object { return Object{Project: ids.ProjectID(p), Kind: ObjectItem, ID: id} }
	run := func(p, id string) Object { return Object{Project: ids.ProjectID(p), Kind: ObjectRun, ID: id} }
	ledger := &unprocessedDouble{objects: []Object{run("p1", "r1"), item("p1", "i2"), item("p2", "i1")}}
	agent := &unprocessedDouble{objects: []Object{item("p1", "i2"), item("p1", "i1")}}
	train := &unprocessedDouble{objects: []Object{run("p1", "r0")}}

	want := map[ids.ProjectID][]Object{
		"p1": {item("p1", "i1"), item("p1", "i2"), run("p1", "r0"), run("p1", "r1")},
		"p2": {item("p2", "i1")},
	}
	got, err := runUnprocessed(ledger, agent, train, ProcessingPositions{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}

	// The order of the sources' objects does not change the result.
	ledger2 := &unprocessedDouble{objects: []Object{item("p2", "i1"), item("p1", "i2"), run("p1", "r1")}}
	agent2 := &unprocessedDouble{objects: []Object{item("p1", "i1"), item("p1", "i2")}}
	got2, err := runUnprocessed(ledger2, agent2, train, ProcessingPositions{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got2, want) {
		t.Fatalf("reordered sources: got %v, want %v", got2, want)
	}

	none, err := runUnprocessed(&unprocessedDouble{}, &unprocessedDouble{}, &unprocessedDouble{}, ProcessingPositions{})
	if err != nil || none == nil || len(none) != 0 {
		t.Fatalf("no objects: got %#v, %v; want empty non-nil map", none, err)
	}
}

func TestCollectUnprocessedPositionsPerSource(t *testing.T) {
	pos := ProcessingPositions{
		Ledger: Positions{"p1": 1},
		Agent:  Positions{"p1": 2},
		Train:  Positions{"p1": 3},
	}
	ledger, agent, train := &unprocessedDouble{}, &unprocessedDouble{}, &unprocessedDouble{}
	if _, err := runUnprocessed(ledger, agent, train, pos); err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		d    *unprocessedDouble
		want Positions
	}{
		"ledger": {ledger, pos.Ledger},
		"agent":  {agent, pos.Agent},
		"train":  {train, pos.Train},
	} {
		if len(c.d.positions) != 1 || !reflect.DeepEqual(c.d.positions[0], c.want) {
			t.Errorf("%s got positions %v, want one call with %v", name, c.d.positions, c.want)
		}
	}
}

func TestCollectUnprocessedError(t *testing.T) {
	errLedger, errAgent, errTrain := errors.New("ledger boom"), errors.New("agent boom"), errors.New("train boom")
	for _, c := range []struct {
		name    string
		l, a, t error
		want    error
		text    string
	}{
		{"ledger", errLedger, nil, nil, errLedger, "ledger unprocessed"},
		{"agent", nil, errAgent, nil, errAgent, "agent unprocessed"},
		{"train", nil, nil, errTrain, errTrain, "train unprocessed"},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := runUnprocessed(&unprocessedDouble{err: c.l}, &unprocessedDouble{err: c.a},
				&unprocessedDouble{err: c.t}, ProcessingPositions{})
			if !errors.Is(err, c.want) {
				t.Fatalf("err %v does not wrap %v", err, c.want)
			}
			if !strings.Contains(err.Error(), c.text) {
				t.Fatalf("err %q does not name %q", err, c.text)
			}
			if got != nil {
				t.Fatalf("got %v with an error, want nil", got)
			}
		})
	}
}

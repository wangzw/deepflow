package dashboard

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/vislake/speed/pkg/clock/clocktest"
)

func allBlocks(seqVector) []BlockName { return BlockNames() }

type txCall struct {
	tx  *gorm.DB
	req ReadRequest
}

// txReader records the transaction and the request of every read.
type txReader struct {
	*fakeReader
	calls *[]txCall
}

func (r txReader) Read(ctx context.Context, tx *gorm.DB, req ReadRequest) (BlockValue, error) {
	*r.calls = append(*r.calls, txCall{tx: tx, req: req})
	return r.fakeReader.Read(ctx, tx, req)
}

// TestStreamReadOneTransaction checks that one read gives every reader and the
// in-transaction function the same transaction and request, and that a failing
// reader, a value of another block, a nil value or a failing in-transaction
// function fails the read without blocks.
func TestStreamReadOneTransaction(t *testing.T) {
	rig := newStreamRig(t)
	ctx := inTenant(t)
	var calls []txCall
	for i, r := range rig.cfg.Readers {
		rig.cfg.Readers[i] = txReader{fakeReader: r.(*fakeReader), calls: &calls}
	}
	var inTx *gorm.DB
	read, err := rig.cfg.readBlocks(ctx, "project-a", allBlocks, func(tx *gorm.DB) error {
		inTx = tx
		return nil
	})
	if err != nil {
		t.Fatalf("readBlocks: %v", err)
	}
	if len(calls) != len(BlockNames()) {
		t.Fatalf("%d reads, want %d", len(calls), len(BlockNames()))
	}
	tx := calls[0].tx
	if tx == nil {
		t.Fatal("readers got a nil tx")
	}
	if _, ok := tx.Statement.ConnPool.(gorm.TxCommitter); !ok {
		t.Fatal("readers got a handle outside a transaction")
	}
	for i, c := range calls {
		if c.tx != tx || c.req.Project != "project-a" || !c.req.Now.Equal(rigStart) {
			t.Errorf("read %d: tx %p, request %+v; want tx %p, project-a at %s", i, c.tx, c.req, tx, rigStart)
		}
	}
	if inTx != tx {
		t.Errorf("in-transaction function got tx %p, want %p", inTx, tx)
	}
	if !read.now.Equal(rigStart) || len(read.blocks) != len(BlockNames()) {
		t.Errorf("read: now %s, %d blocks; want %s and %d", read.now, len(read.blocks), rigStart, len(BlockNames()))
	}
	want, _ := json.Marshal(UnitsBlock{})
	if got := read.blocks[BlockUnits]; string(got) != string(want) {
		t.Errorf("units encoded as %s, want %s", got, want)
	}

	boom := errors.New("boom")
	failures := []struct {
		name   string
		script func()
		inTx   func(*gorm.DB) error
		is     error
		text   string
	}{
		{"reader error", func() { rig.readers[BlockUnits].script(nil, boom) }, nil, boom, `"units"`},
		{"value of another block", func() { rig.readers[BlockUnits].script(TrainBlock{}, nil) }, nil, nil, `of block "train"`},
		{"nil value", func() { rig.readers[BlockUnits].script((*UnitsBlock)(nil), nil) }, nil, nil, "no value"},
		{"in-transaction error", func() {}, func(*gorm.DB) error { return boom }, boom, "boom"},
	}
	for _, f := range failures {
		t.Run(f.name, func(t *testing.T) {
			f.script()
			defer rig.readers[BlockUnits].script(UnitsBlock{}, nil)
			read, err := rig.cfg.readBlocks(ctx, "", allBlocks, f.inTx)
			if err == nil || !strings.Contains(err.Error(), f.text) || (f.is != nil && !errors.Is(err, f.is)) {
				t.Errorf("readBlocks error = %v, want one matching %v and containing %s", err, f.is, f.text)
			}
			if read.blocks != nil {
				t.Errorf("readBlocks returned blocks %v with its error", read.blocks)
			}
		})
	}

	t.Run("nothing to read", func(t *testing.T) {
		before := rig.readers[BlockUnits].readCount()
		read, err := rig.cfg.readBlocks(ctx, "", func(seqVector) []BlockName { return nil }, nil)
		if err != nil || len(read.blocks) != 0 || rig.readers[BlockUnits].readCount() != before {
			t.Errorf("readBlocks(no block) = %d blocks, %v, reads %d→%d; want none, nil and no read",
				len(read.blocks), err, before, rig.readers[BlockUnits].readCount())
		}
	})
}

// TestStreamReadRecordsSequencesFirst checks that the sequence vector is
// recorded before the blocks are read, so a change during the read stays
// ahead of it.
func TestStreamReadRecordsSequencesFirst(t *testing.T) {
	rig := newStreamRig(t)
	ctx := inTenant(t)
	rig.seqs[SourceLedger].Bump()
	pending := rig.readers[BlockPending]
	pending.hold()
	t.Cleanup(pending.release)

	type outcome struct {
		picked seqVector
		read   blockRead
		err    error
	}
	done := make(chan outcome, 1)
	go func() {
		var o outcome
		o.read, o.err = rig.cfg.readBlocks(ctx, "", func(v seqVector) []BlockName {
			o.picked = v
			return BlockNames()
		}, nil)
		done <- o
	}()
	select {
	case <-pending.entered:
	case <-time.After(testGuard):
		t.Fatal("the pending reader was not reached")
	}
	rig.seqs[SourceLedger].Bump()
	pending.release()

	var o outcome
	select {
	case o = <-done:
	case <-time.After(testGuard):
		t.Fatal("readBlocks did not return")
	}
	if o.err != nil {
		t.Fatalf("readBlocks: %v", o.err)
	}
	if got := o.read.seqs[SourceLedger]; got != 1 {
		t.Errorf("recorded ledger sequence %d, want 1 (before the bump during the read)", got)
	}
	if len(o.read.seqs) != len(Sources()) {
		t.Errorf("recorded %d sources, want %d", len(o.read.seqs), len(Sources()))
	}
	for s, v := range o.read.seqs {
		if o.picked[s] != v {
			t.Errorf("pick saw %s at %d, the read recorded %d", s, o.picked[s], v)
		}
	}
}

// TestStreamAffectedBlocks checks that a change of a source selects exactly
// the blocks that watch it.
func TestStreamAffectedBlocks(t *testing.T) {
	for _, s := range Sources() {
		var want []BlockName
		for _, n := range BlockNames() {
			if slices.Contains(SourcesOf(n), s) {
				want = append(want, n)
			}
		}
		if got := affectedBlocks([]Source{s}); len(got) == 0 || !slices.Equal(got, want) {
			t.Errorf("affectedBlocks(%s) = %v, want %v", s, got, want)
		}
	}
	cases := []struct {
		changed []Source
		want    []BlockName
	}{
		{[]Source{SourceIntake}, []BlockName{BlockConversations}},
		{[]Source{SourceTelemetry}, []BlockName{BlockUsage}},
		{[]Source{SourceTelemetry, SourceIntake}, []BlockName{BlockUsage, BlockConversations}},
		{nil, nil},
	}
	for _, c := range cases {
		if got := affectedBlocks(c.changed); !slices.Equal(got, c.want) {
			t.Errorf("affectedBlocks(%v) = %v, want %v", c.changed, got, c.want)
		}
	}
}

// TestStreamTodayInLocation checks that the date of a moment is its calendar
// day in the configured location.
func TestStreamTodayInLocation(t *testing.T) {
	at := time.Date(2027, 3, 1, 23, 30, 0, 0, time.UTC)
	cases := []struct {
		loc  *time.Location
		want Date
	}{
		{time.FixedZone("UTC+8", 8*60*60), "2027-03-02"},
		{time.UTC, "2027-03-01"},
	}
	for _, c := range cases {
		if got := (streamConfig{Location: c.loc}).today(at); got != c.want {
			t.Errorf("today(%s) in %s = %s, want %s", at, c.loc, got, c.want)
		}
	}
}

// TestStreamConfigRefusesIncomplete checks that validation names each missing
// or invalid part of the configuration and applies the defaults.
func TestStreamConfigRefusesIncomplete(t *testing.T) {
	complete := func() streamConfig {
		return streamConfig{
			DB: &gorm.DB{}, Readers: everyReader(), Waiters: everyWaiter(),
			Feeds: newFakeFeeds(), Clock: clocktest.New(rigStart),
		}
	}
	cases := []struct {
		name string
		edit func(*streamConfig)
		want []string
	}{
		{"missing reader", func(c *streamConfig) { c.Readers = c.Readers[1:] }, []string{`no reader for "projects"`}},
		{"missing waiter", func(c *streamConfig) { delete(c.Waiters, SourceFlow) }, []string{`no waiter for "flow"`}},
		{"nil DB", func(c *streamConfig) { c.DB = nil }, []string{"no database handle"}},
		{"nil Feeds", func(c *streamConfig) { c.Feeds = nil }, []string{"no conversation feeds"}},
		{"nil Clock", func(c *streamConfig) { c.Clock = nil }, []string{"no clock"}},
		{"negative write timeout", func(c *streamConfig) { c.WriteTimeout = -time.Second }, []string{"negative write timeout -1s"}},
		{"empty", func(c *streamConfig) { *c = streamConfig{} }, []string{
			`no reader for "projects"`, `no waiter for "flow"`, "no database handle", "no conversation feeds", "no clock",
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cfg := complete()
			c.edit(&cfg)
			_, err := cfg.validate()
			if err == nil {
				t.Fatal("validate() = nil, want an error")
			}
			for _, w := range c.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("validate() = %q, want it to name %q", err, w)
				}
			}
		})
	}

	got, err := complete().validate()
	if err != nil || got.Location != time.Local || got.WriteTimeout != 10*time.Second {
		t.Errorf("validate() defaults: location %v, write timeout %s, %v; want Local, 10s, nil", got.Location, got.WriteTimeout, err)
	}
	east := time.FixedZone("UTC+8", 8*60*60)
	cfg := complete()
	cfg.Location, cfg.WriteTimeout = east, 3*time.Second
	if got, err = cfg.validate(); err != nil || got.Location != east || got.WriteTimeout != 3*time.Second {
		t.Errorf("validate() kept location %v, write timeout %s, %v; want UTC+8, 3s, nil", got.Location, got.WriteTimeout, err)
	}
}

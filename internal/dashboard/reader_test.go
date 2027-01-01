package dashboard

import (
	"context"
	"strings"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
)

type namedReader BlockName

func (r namedReader) Name() BlockName { return BlockName(r) }

func (r namedReader) Read(context.Context, *gorm.DB, ReadRequest) (BlockValue, error) {
	v, _ := NewBlockValue(BlockName(r))
	return v, nil
}

type stillWaiter struct{}

func (stillWaiter) ChangeSeq() uint64 { return 0 }

func (stillWaiter) WaitChange(ctx context.Context, _ uint64) (uint64, error) {
	<-ctx.Done()
	return 0, ctx.Err()
}

func everyReader() []BlockReader {
	var rs []BlockReader
	for _, n := range BlockNames() {
		rs = append(rs, namedReader(n))
	}
	return rs
}

func everyWaiter() Waiters {
	w := Waiters{}
	for _, s := range Sources() {
		w[s] = stillWaiter{}
	}
	return w
}

// TestCheckReadersCoversEveryBlock checks that one reader per block name
// passes and that a missing, repeated, unknown or nil reader fails with an
// error naming it.
func TestCheckReadersCoversEveryBlock(t *testing.T) {
	if err := CheckReaders(everyReader()); err != nil {
		t.Fatalf("CheckReaders(one per name) = %v, want nil", err)
	}

	cases := []struct {
		name  string
		edit  func([]BlockReader) []BlockReader
		names []string
	}{
		{"missing", func(rs []BlockReader) []BlockReader {
			return rs[1:]
		}, []string{`"projects"`}},
		{"repeated", func(rs []BlockReader) []BlockReader {
			return append(rs, namedReader(BlockUnits))
		}, []string{`"units"`}},
		{"unknown", func(rs []BlockReader) []BlockReader {
			return append(rs, namedReader("elsewhere"))
		}, []string{`"elsewhere"`}},
		{"nil", func(rs []BlockReader) []BlockReader {
			rs[2] = nil
			return rs
		}, []string{"index 2", `"pending"`}},
		{"several", func(rs []BlockReader) []BlockReader {
			return append(rs[:8], namedReader(BlockTrain))
		}, []string{`"usage"`, `"conversations"`, `"train"`}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := CheckReaders(c.edit(everyReader()))
			if err == nil {
				t.Fatal("CheckReaders = nil, want an error")
			}
			for _, n := range c.names {
				if !strings.Contains(err.Error(), n) {
					t.Errorf("CheckReaders = %q, does not name %s", err, n)
				}
			}
		})
	}

	if err := CheckReaders(nil); err == nil {
		t.Error("CheckReaders(nil) = nil, want an error")
	}
}

// TestWaitersValidate checks that a waiter for each of the eight sources
// passes and that a missing, nil or unknown source fails with an error naming
// it.
func TestWaitersValidate(t *testing.T) {
	if err := everyWaiter().Validate(); err != nil {
		t.Fatalf("Validate(all eight) = %v, want nil", err)
	}

	var nilWaiter changeseq.Waiter
	cases := []struct {
		name  string
		edit  func(Waiters)
		names []string
	}{
		{"missing", func(w Waiters) { delete(w, SourceTelemetry) }, []string{`"telemetry"`}},
		{"nil", func(w Waiters) { w[SourceIntake] = nilWaiter }, []string{`"intake"`}},
		{"unknown", func(w Waiters) { w["elsewhere"] = stillWaiter{} }, []string{`"elsewhere"`}},
		{"several", func(w Waiters) {
			delete(w, SourceExternal)
			w[SourceFlow] = nil
		}, []string{`"external"`, `"flow"`}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			w := everyWaiter()
			c.edit(w)
			err := w.Validate()
			if err == nil {
				t.Fatal("Validate = nil, want an error")
			}
			for _, n := range c.names {
				if !strings.Contains(err.Error(), n) {
					t.Errorf("Validate = %q, does not name %s", err, n)
				}
			}
		})
	}

	if err := Waiters(nil).Validate(); err == nil {
		t.Error("Validate(nil) = nil, want an error")
	}
}

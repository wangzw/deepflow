package agent

import (
	"errors"
	"math"
	"reflect"
	"testing"

	"github.com/wangzw/deepflow/internal/base/money"
)

func mu(model string, in, out, cr, cw int64) ModelUsage {
	return ModelUsage{model, Tokens{in, out, cr, cw}}
}

func TestUsageAdd(t *testing.T) {
	a := Usage{Models: []ModelUsage{mu("sonnet", 1, 2, 3, 4), mu("opus", 10, 0, 0, 0)}, Cost: 100}
	b := Usage{Models: []ModelUsage{mu("haiku", 5, 5, 5, 5), mu("sonnet", 1, 1, 1, 1)}, Cost: 50, NoCost: true}
	got, err := a.Add(b)
	if err != nil {
		t.Fatal(err)
	}
	want := Usage{
		Models: []ModelUsage{mu("haiku", 5, 5, 5, 5), mu("opus", 10, 0, 0, 0), mu("sonnet", 2, 3, 4, 5)},
		Cost:   150,
		NoCost: true,
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Add = %+v, want %+v", got, want)
	}
	if got.Total() != (Tokens{17, 8, 9, 10}) || got.Total().Total() != 44 {
		t.Errorf("Total = %+v", got.Total())
	}
	empty, err := Usage{}.Add(Usage{})
	if err != nil || len(empty.Models) != 0 || empty.Cost != 0 || empty.NoCost {
		t.Errorf("empty Add = %+v, %v", empty, err)
	}
	if _, err := (Usage{Cost: math.MaxInt64}).Add(Usage{Cost: 1}); !errors.Is(err, money.ErrOverflow) {
		t.Errorf("overflow error = %v", err)
	}
}

func TestUsageSub(t *testing.T) {
	u := Usage{Models: []ModelUsage{mu("opus", 10, 10, 10, 10), mu("sonnet", 5, 5, 5, 5)}, Cost: 300}
	base := Usage{Models: []ModelUsage{mu("sonnet", 2, 3, 4, 5)}, Cost: 100}
	got, err := u.Sub(base)
	if err != nil {
		t.Fatal(err)
	}
	want := Usage{Models: []ModelUsage{mu("opus", 10, 10, 10, 10), mu("sonnet", 3, 2, 1, 0)}, Cost: 200}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Sub = %+v, want %+v", got, want)
	}

	zero, err := u.Sub(u)
	if err != nil || zero.Cost != 0 || zero.Total() != (Tokens{}) {
		t.Errorf("equal Sub = %+v, %v", zero, err)
	}

	decreased := map[string]Usage{
		"count":   {Models: []ModelUsage{mu("sonnet", 6, 0, 0, 0)}},
		"cost":    {Cost: 301},
		"missing": {Models: []ModelUsage{mu("haiku", 0, 0, 0, 0)}},
	}
	for name, b := range decreased {
		if _, err = u.Sub(b); !errors.Is(err, ErrUsageDecreased) {
			t.Errorf("%s: error = %v, want ErrUsageDecreased", name, err)
		}
	}
	if _, err = u.Sub(Usage{Cost: -1}); !errors.Is(err, ErrInvalidRequest) {
		t.Errorf("negative base cost error = %v", err)
	}
	if _, err = u.Sub(Usage{Models: []ModelUsage{mu("sonnet", -1, 0, 0, 0)}}); !errors.Is(err, ErrInvalidRequest) {
		t.Errorf("negative base count error = %v", err)
	}

	nc, err := u.Sub(Usage{NoCost: true})
	if err != nil || !nc.NoCost {
		t.Errorf("NoCost from base: %+v, %v", nc, err)
	}
	nc, err = Usage{NoCost: true}.Sub(Usage{})
	if err != nil || !nc.NoCost {
		t.Errorf("NoCost from receiver: %+v, %v", nc, err)
	}
}

package dashboard

import (
	"context"
	"slices"
	"sync"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

var _ sessionLabels = (*fakeSessionLabels)(nil)

// fakeLabelsCall is one call a fakeSessionLabels received.
type fakeLabelsCall struct {
	Sessions []ids.SessionID
	NilTx    bool
}

// fakeSessionLabels returns the labels it is scripted with for the sessions
// asked for and leaves the others out. While fail is set every call is
// recorded and returns it. Like the real port it refuses a call without a
// tenant.
type fakeSessionLabels struct {
	mu     sync.Mutex
	labels map[ids.SessionID]SessionLabel
	fail   error
	log    []fakeLabelsCall
}

func (f *fakeSessionLabels) Labels(ctx context.Context, tx *gorm.DB, sessions []ids.SessionID) (map[ids.SessionID]SessionLabel, error) {
	if err := requireTenant(ctx); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.log = append(f.log, fakeLabelsCall{Sessions: slices.Clone(sessions), NilTx: tx == nil})
	if f.fail != nil {
		return nil, f.fail
	}
	out := map[ids.SessionID]SessionLabel{}
	for _, s := range sessions {
		if l, ok := f.labels[s]; ok {
			out[s] = l
		}
	}
	return out, nil
}

// setFail makes every later call return err; nil stops it.
func (f *fakeSessionLabels) setFail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fail = err
}

// calls returns the calls received so far.
func (f *fakeSessionLabels) calls() []fakeLabelsCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.log)
}

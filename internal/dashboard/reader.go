package dashboard

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// ReadRequest says what one read of the blocks is for. Project narrows every
// block except BlockProjects to one project; empty means all projects. Now is
// the moment of the read, sent as the event's now; host-local dates derive
// from it.
type ReadRequest struct {
	Project ids.ProjectID
	Now     time.Time
}

// BlockReader reads one block. Read runs in the caller's read-only
// transaction tx; a nil tx makes it open one with dbtx.ReadOnly. It takes the
// tenant from ctx and returns tenant.ErrNoTenantInContext unchanged when ctx
// has none. Any other error is a failure of a lower module, on which the
// caller closes the connection. The value returned has Block() equal to
// Name(). A reader keeps no state per connection and is safe for concurrent
// use.
type BlockReader interface {
	Name() BlockName
	Read(ctx context.Context, tx *gorm.DB, r ReadRequest) (BlockValue, error)
}

// CheckReaders returns nil when every name of BlockNames is served by exactly
// one reader of rs. Otherwise the error names each missing, repeated or
// unknown block name and the index of each nil reader.
func CheckReaders(rs []BlockReader) error {
	served := map[BlockName]int{}
	var problems []string
	for i, r := range rs {
		if r == nil {
			problems = append(problems, fmt.Sprintf("nil reader at index %d", i))
			continue
		}
		served[r.Name()]++
	}
	known := map[BlockName]bool{}
	for _, n := range BlockNames() {
		known[n] = true
		switch c := served[n]; {
		case c == 0:
			problems = append(problems, fmt.Sprintf("no reader for %q", n))
		case c > 1:
			problems = append(problems, fmt.Sprintf("%d readers for %q", c, n))
		}
	}
	for _, r := range rs {
		if r != nil && !known[r.Name()] {
			problems = append(problems, fmt.Sprintf("reader for unknown block %q", r.Name()))
		}
	}
	return joinProblems("dashboard: block readers", problems)
}

// Waiters holds the change sequence of every source, by source.
type Waiters map[Source]changeseq.Waiter

// Validate returns nil when w holds a non-nil waiter for each of the eight
// Sources and nothing else. Otherwise the error names each missing, nil or
// unknown source.
func (w Waiters) Validate() error {
	var problems []string
	known := map[Source]bool{}
	for _, s := range Sources() {
		known[s] = true
		waiter, ok := w[s]
		switch {
		case !ok:
			problems = append(problems, fmt.Sprintf("no waiter for %q", s))
		case waiter == nil:
			problems = append(problems, fmt.Sprintf("nil waiter for %q", s))
		}
	}
	var unknown []string
	for s := range w {
		if !known[s] {
			unknown = append(unknown, fmt.Sprintf("waiter for unknown source %q", s))
		}
	}
	slices.Sort(unknown)
	return joinProblems("dashboard: waiters", append(problems, unknown...))
}

// Markdown renders the Markdown that sessions write into restricted HTML:
// paragraphs, lists of up to two levels, one level of quotes, code, emphasis
// and http or https links. Anything else, raw HTML included, becomes escaped
// text, so neither method fails. Inline emits no block element. Safe for
// concurrent use.
type Markdown interface {
	Block(text string) HTML
	Inline(text string) HTML
}

func joinProblems(what string, problems []string) error {
	if len(problems) == 0 {
		return nil
	}
	return errors.New(what + ": " + strings.Join(problems, "; "))
}

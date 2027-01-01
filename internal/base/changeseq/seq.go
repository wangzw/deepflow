package changeseq

import (
	"context"

	"github.com/vislake/speed/pkg/loop"
)

type sequence struct {
	seq loop.Sequence
}

// New returns a Seq at 0 that is safe for concurrent use.
func New() Seq {
	return &sequence{}
}

func (s *sequence) ChangeSeq() uint64 {
	return s.seq.Current()
}

func (s *sequence) Bump() {
	s.seq.Bump()
}

func (s *sequence) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	return s.seq.Wait(ctx, seen)
}

package intake

import (
	"context"
	"errors"
	"fmt"

	"github.com/vislake/speed/pkg/clock"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
)

// conversationsConfig holds what the conversation service depends on. Every
// field is required.
type conversationsConfig struct {
	// DB is the handle the service opens its own transactions on; it must not
	// be a transaction itself.
	DB       *gorm.DB
	Projects RegisteredProjects
	Flow     DiscardFlow
	Dispatch dispatcher
	Digest   digester
	Live     liveReplies
	// Seq is intake's process-wide change sequence; the service bumps it once
	// after each of its commits and serves ChangeSeq and WaitChange from it.
	Seq   changeseq.Seq
	Clock clock.Clock
}

// conversationService implements Conversations over its configuration. It
// keeps no state of its own and is safe for concurrent use when its
// dependencies are.
type conversationService struct {
	c conversationsConfig
}

// newConversations returns the conversation service over c, or an error that
// names every missing field.
func newConversations(c conversationsConfig) (*conversationService, error) {
	var errs []error
	for _, f := range []struct {
		name    string
		missing bool
	}{
		{"DB", c.DB == nil},
		{"Projects", c.Projects == nil},
		{"Flow", c.Flow == nil},
		{"Dispatch", c.Dispatch == nil},
		{"Digest", c.Digest == nil},
		{"Live", c.Live == nil},
		{"Seq", c.Seq == nil},
		{"Clock", c.Clock == nil},
	} {
		if f.missing {
			errs = append(errs, fmt.Errorf("intake: conversations config: %s is required", f.name))
		}
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return &conversationService{c: c}, nil
}

func (s *conversationService) ChangeSeq() uint64 { return s.c.Seq.ChangeSeq() }

func (s *conversationService) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	return s.c.Seq.WaitChange(ctx, seen)
}

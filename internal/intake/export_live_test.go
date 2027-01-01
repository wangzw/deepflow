package intake

import (
	"context"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Exports of the live-reply service for the external test package.
type (
	LiveConfig  = liveConfig
	LiveService = liveService
)

var LiveNew = newLiveReplies

func LiveRead(ctx context.Context, s *LiveService, conv ids.ConversationID, from LivePosition) (LiveReply, error) {
	return s.read(ctx, conv, from)
}

func LiveWatch(ctx context.Context, s *LiveService, conv ids.ConversationID, run ids.RunID) {
	s.watch(ctx, conv, run)
}

func LiveStop(ctx context.Context, s *LiveService) error {
	return s.stop(ctx)
}

// LiveFollower returns the run kept for conv of tenant id and a channel
// closed when that run's follower has returned; ok is false when none is kept.
func LiveFollower(s *LiveService, id tenant.ID, conv ids.ConversationID) (run ids.RunID, done <-chan struct{}, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.runs[liveKey{tenant: id, conv: conv}]
	if r == nil {
		return "", nil, false
	}
	return r.run, r.done, true
}

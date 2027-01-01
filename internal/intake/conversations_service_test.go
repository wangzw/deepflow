package intake

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

type conversationStubProjects struct{}

func (conversationStubProjects) ProjectRegistered(context.Context, *gorm.DB, ids.ProjectID) (bool, error) {
	return false, nil
}

type conversationStubFlow struct{}

func (conversationStubFlow) DiscardConversation(context.Context, ids.ConversationID, ids.SessionID, ids.IdempotencyKey) error {
	return nil
}

func conversationFullConfig(seq *fakeSeq) conversationsConfig {
	return conversationsConfig{
		DB:       &gorm.DB{},
		Projects: conversationStubProjects{},
		Flow:     conversationStubFlow{},
		Dispatch: &fakeDispatcher{},
		Digest:   &fakeDigester{},
		Live:     &fakeLiveReplies{},
		Seq:      seq,
		Clock:    clocktest.New(time.Date(2026, 5, 1, 9, 0, 0, 0, time.UTC)),
	}
}

// TestNewConversationsRequiresDependencies checks that newConversations
// refuses a configuration with a missing field and names that field.
func TestNewConversationsRequiresDependencies(t *testing.T) {
	if _, err := newConversations(conversationFullConfig(&fakeSeq{})); err != nil {
		t.Fatalf("full config: %v", err)
	}
	drop := map[string]func(*conversationsConfig){
		"DB":       func(c *conversationsConfig) { c.DB = nil },
		"Projects": func(c *conversationsConfig) { c.Projects = nil },
		"Flow":     func(c *conversationsConfig) { c.Flow = nil },
		"Dispatch": func(c *conversationsConfig) { c.Dispatch = nil },
		"Digest":   func(c *conversationsConfig) { c.Digest = nil },
		"Live":     func(c *conversationsConfig) { c.Live = nil },
		"Seq":      func(c *conversationsConfig) { c.Seq = nil },
		"Clock":    func(c *conversationsConfig) { c.Clock = nil },
	}
	for field, unset := range drop {
		t.Run(field, func(t *testing.T) {
			c := conversationFullConfig(&fakeSeq{})
			unset(&c)
			svc, err := newConversations(c)
			if err == nil || svc != nil {
				t.Fatalf("newConversations without %s = %v, %v; want an error", field, svc, err)
			}
			if want := field + " is required"; !strings.Contains(err.Error(), want) {
				t.Errorf("error %q does not contain %q", err, want)
			}
			for other := range drop {
				if other != field && strings.Contains(err.Error(), other+" is required") {
					t.Errorf("error %q names %s, which is set", err, other)
				}
			}
		})
	}
	_, err := newConversations(conversationsConfig{})
	if err == nil {
		t.Fatal("empty config accepted")
	}
	for field := range drop {
		if !strings.Contains(err.Error(), field+" is required") {
			t.Errorf("empty config error %q does not name %s", err, field)
		}
	}
}

// TestConversationsWaiterIsIntakeSequence checks that ChangeSeq and WaitChange
// are the configured sequence's, including the end of the context.
func TestConversationsWaiterIsIntakeSequence(t *testing.T) {
	seq := &fakeSeq{}
	svc, err := newConversations(conversationFullConfig(seq))
	if err != nil {
		t.Fatalf("newConversations: %v", err)
	}
	seq.Bump()
	if got := svc.ChangeSeq(); got != 1 || got != seq.ChangeSeq() {
		t.Fatalf("ChangeSeq = %d, want the sequence's 1", got)
	}

	ended, cancel := context.WithCancel(context.Background())
	cancel()
	if got, err := svc.WaitChange(ended, 1); !errors.Is(err, context.Canceled) || got != 1 {
		t.Errorf("WaitChange with an ended context = %d, %v; want 1, %v", got, err, context.Canceled)
	}

	type result struct {
		seq uint64
		err error
	}
	done := make(chan result, 1)
	go func() {
		got, err := svc.WaitChange(context.Background(), 1)
		done <- result{got, err}
	}()
	seq.Bump()
	if r := <-done; r.err != nil || r.seq != 2 {
		t.Errorf("WaitChange after a bump = %d, %v; want 2, nil", r.seq, r.err)
	}
	if n := seq.bumpCount(); n != 2 {
		t.Errorf("bumps = %d, want only the test's 2", n)
	}
}

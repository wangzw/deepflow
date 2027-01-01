package intake_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/log"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
)

// dispatchTellText is the text of the tell in the relay tests, forwarded as
// user words.
const dispatchTellText = "is U still needed?"

// dispatchRelayCase is an asking conversation with a tell keyed k1, and a
// target conversation whose assistant received the tell's words, forwarded
// under a key, in run-1 of session-1.
type dispatchRelayCase struct {
	r      *dispatchRig
	ctx    context.Context
	logs   *bytes.Buffer
	asking ids.ConversationID
	target ids.ConversationID
	tell   intake.Entry
	words  intake.EntryNo
}

// newDispatchRelayCase forwards the tell's words under the key forwarded
// returns for the asking conversation, with the dispatcher's own relay.
func newDispatchRelayCase(t *testing.T, forwarded func(asking ids.ConversationID) string) dispatchRelayCase {
	t.Helper()
	c := dispatchRelayCase{r: newDispatchRig(t), logs: &bytes.Buffer{}}
	intake.UseTellAnswers(c.r.d)
	c.ctx = log.WithLogger(inTenant(t, tenantA), slog.New(slog.NewJSONHandler(c.logs, nil)))
	c.asking, c.target = ids.New[ids.ConversationID](), ids.New[ids.ConversationID]()
	c.r.conversation(t, c.ctx, c.asking)
	c.r.conversation(t, c.ctx, c.target)
	c.tell, _ = appendIn(t, c.ctx, c.r.h, intake.NewEntry{
		Conversation: c.asking, Kind: intake.EntryTell, Time: born, Text: dispatchTellText, Key: "k1",
		Session: "session-t", Outcome: string(intake.TellHandedToEngine), Settled: true,
	})
	commit(t, c.ctx, c.r.h, func(tx *gorm.DB) error {
		e := words(c.target, dispatchTellText, forwarded(c.asking))
		e.FromConversation = c.asking
		got, _, err := intake.AppendEntry(c.ctx, tx, e)
		if err != nil {
			return err
		}
		c.words = got.No
		_, err = intake.DispatchAccept(c.ctx, c.r.d, tx, c.target, got.No)
		return err
	})
	c.r.record(t, c.ctx, c.target, dispatchSession, "run-1")
	return c
}

// answers returns the answer entries of conv in order.
func (c dispatchRelayCase) answers(t *testing.T, conv ids.ConversationID) []intake.EntryRow {
	t.Helper()
	var rows []intake.EntryRow
	if err := c.r.h.WithContext(c.ctx).Where("conversation_id = ? AND kind = ?", string(conv), string(intake.EntryAnswer)).
		Order("no").Find(&rows).Error; err != nil {
		t.Fatalf("read answers: %v", err)
	}
	return rows
}

// TestTellAnswersRegisterRelayedReplies checks that the valid result of the
// assistant session a tell reached registers, in the asking conversation, a
// settled answer to that tell from the replying session, keyed by the
// forwarded words, and that forwarded words whose key names another
// conversation are logged as a defect and answered nowhere.
func TestTellAnswersRegisterRelayedReplies(t *testing.T) {
	check := func(t *testing.T, c dispatchRelayCase, answers intake.EntryNo, text string) {
		t.Helper()
		got := c.answers(t, c.asking)
		if len(got) != 1 {
			t.Fatalf("answers in the asking conversation = %+v, want one", got)
		}
		a := got[0]
		if a.Kind != string(intake.EntryAnswer) || !a.Settled || a.SessionID != string(dispatchSession) || a.AnswersNo != int64(answers) ||
			a.Words != dispatchTellText || a.Text != text || !a.CreatedAt.Equal(dispatchNow) {
			t.Errorf("answer = %+v, want settled, from %s, answering %d with words %q and text %q at %v",
				a, dispatchSession, answers, dispatchTellText, text, dispatchNow)
		}
		if want := string(c.target) + ":" + intake.MessageID(c.words); a.Key != want {
			t.Errorf("answer key = %q, want %q", a.Key, want)
		}
	}
	t.Run("addressed reply", func(t *testing.T) {
		c := newDispatchRelayCase(t, func(asking ids.ConversationID) string { return string(asking) + ":k1" })
		c.r.apply(t, c.ctx, dispatchOutcome("run-1", intake.AssistantOutcome{Kind: intake.OutcomeValidResult, Replies: []intake.AssistantReply{
			{To: intake.MessageID(c.words), Text: "yes, keep it"}, {Text: "anything else?"},
		}}))
		check(t, c, c.tell.No, "yes, keep it")
	})
	t.Run("no tell registered", func(t *testing.T) {
		c := newDispatchRelayCase(t, func(asking ids.ConversationID) string { return string(asking) + ":k9" })
		c.r.apply(t, c.ctx, dispatchOutcome("run-1", dispatchValid()))
		check(t, c, 0, "done")
	})
	t.Run("key names another conversation", func(t *testing.T) {
		other := ids.New[ids.ConversationID]()
		c := newDispatchRelayCase(t, func(ids.ConversationID) string { return string(other) + ":k1" })
		c.r.conversation(t, c.ctx, other)
		c.r.apply(t, c.ctx, dispatchOutcome("run-1", dispatchValid()))
		for _, conv := range []ids.ConversationID{c.asking, other} {
			if got := c.answers(t, conv); len(got) != 0 {
				t.Errorf("answers in %s = %+v, want none", conv, got)
			}
		}
		if replies := dispatchReplies(t, c.ctx, c.r.h, c.target); len(replies) != 1 {
			t.Errorf("replies = %+v, want the valid result's", replies)
		}
		if logs := c.logs.String(); !strings.Contains(logs, `"level":"ERROR"`) || !strings.Contains(logs, "defect") || !strings.Contains(logs, string(other)+":k1") {
			t.Errorf("log lacks the defect of the forwarded key:\n%s", logs)
		}
	})
}

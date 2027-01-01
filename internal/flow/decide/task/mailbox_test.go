package task_test

import (
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/decide/task"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// TestTaskMailbox checks the writes that put a thing into the architect's
// mailbox and that declare a task verified with nothing to follow.
func TestTaskMailbox(t *testing.T) {
	t.Run("mail", func(t *testing.T) {
		e := core.MailboxEntry{Kind: flow.MailboxApproved, Units: []ids.ItemID{unitA}, Since: at(3)}
		w := task.Mail(theTask, e)
		if w.Task != theTask || w.Removed || w.Entry.Kind != flow.MailboxApproved || w.Entry.Since != at(3) || len(w.Entry.Units) != 1 {
			t.Errorf("Mail = %+v", w)
		}
	})

	t.Run("verified and done", func(t *testing.T) {
		writes := task.VerifiedAndDone(theTask, "all criteria met")
		if len(writes) != 2 {
			t.Fatalf("%d writes, want 2", len(writes))
		}
		passed, ok := writes[0].(port.RecordEvent)
		if !ok || passed.Item != theTask || passed.Payload != (port.VerificationPassed{Grounds: "all criteria met"}) {
			t.Errorf("first write %+v", writes[0])
		}
		done, ok := writes[1].(port.RecordEvent)
		if !ok || done.Item != theTask || done.Payload != (port.NoMoreUnits{}) {
			t.Errorf("second write %+v", writes[1])
		}
		for _, w := range writes {
			if by := w.(port.RecordEvent).By; by.Registrant.Kind != port.RegistrantKindEngine || by.Reason == "" {
				t.Errorf("registered by %+v, want the engine with a reason", by)
			}
		}
	})
}

package intake

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Exports of tellAssistant for the external test package.
type (
	TellAssistantRequest = tellAssistantRequest
	TellAcceptCall       = acceptCall
)

var TellAssistant = tellAssistant

// TellDispatcher is fakeDispatcher for the external test package. OnAccept
// and OnWake, when set, run before the call is recorded.
type TellDispatcher struct {
	fake     fakeDispatcher
	OnAccept func(tx *gorm.DB, conv ids.ConversationID, no EntryNo)
	OnWake   func(conv ids.ConversationID)
}

// AnswerDeliver, AnswerResume and AnswerError set what accept answers.
func (d *TellDispatcher) AnswerDeliver()        { d.fake.result, d.fake.err = acceptDeliver, nil }
func (d *TellDispatcher) AnswerResume()         { d.fake.result, d.fake.err = acceptResume, nil }
func (d *TellDispatcher) AnswerError(err error) { d.fake.err = err }

// Accepts and Wakes return the calls recorded so far.
func (d *TellDispatcher) Accepts() []TellAcceptCall   { return d.fake.acceptCalls() }
func (d *TellDispatcher) Wakes() []ids.ConversationID { return d.fake.wakes() }

func (d *TellDispatcher) accept(ctx context.Context, tx *gorm.DB, conv ids.ConversationID, no EntryNo) (acceptance, error) {
	if d.OnAccept != nil {
		d.OnAccept(tx, conv, no)
	}
	return d.fake.accept(ctx, tx, conv, no)
}

func (d *TellDispatcher) wake(conv ids.ConversationID) {
	if d.OnWake != nil {
		d.OnWake(conv)
	}
	d.fake.wake(conv)
}

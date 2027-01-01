package intake

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	speedhttp "github.com/vislake/speed/pkg/http"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
)

const tellProblemFlowFailed = "intake.flow-failed"

// tellDeps is what the tell tool and the reply reader need. The assembly
// fills in every field; Now is the clock entries are registered by.
type tellDeps struct {
	DB         *gorm.DB
	Dispatcher dispatcher
	Flow       TellFlow
	Seq        bumper
	Now        func() time.Time
}

// tellIn is the body of session_tell.
type tellIn struct {
	Key     string `json:"key" required:"true" description:"Your identifier for these words, unique in this conversation: a call repeated with the same key returns the first result and says nothing again. At most 218 bytes, no blanks or control characters."`
	Session string `json:"session" required:"true" description:"The identifier of the session to speak to."`
	Text    string `json:"text" required:"true" description:"The words to say."`
}

// tellOut is the answer of session_tell.
type tellOut struct {
	ID      string `json:"id" description:"The identifier of the words: query_get with kind intake.tells and this id returns them with every answer."`
	Outcome string `json:"outcome" description:"delivered, handed-to-engine or ended."`
	Reason  string `json:"reason" description:"Why the words got this outcome, when one was given; always for ended."`
}

// tellTools builds the tell tool, open to assistant sessions only.
func tellTools(g toolGuard, d tellDeps) []tool {
	return []tool{newTool(g, tellOperation(), AudienceAssistant, tellHandler(d))}
}

// tellOperation declares session_tell.
func tellOperation() speedhttp.Operation[tellIn, tellOut] {
	return speedhttp.NewOperation[tellIn, tellOut](
		"session_tell", http.MethodPost, "/api/tools/intake/session/tell",
		"Say something to another session",
		"Registers the words in the user's name and hands them to the session; answers at once with their identifier and outcome.",
		&speedhttp.RequestBody{MediaType: "application/json", Description: "Your key, the target session and the words.", Required: true},
		speedhttp.Failures(toolFailures(AudienceAssistant), speedhttp.Response{
			Status: http.StatusOK, Description: "The identifier and outcome of the words.",
			Body: &speedhttp.Body{MediaType: "application/json"},
		},
			speedhttp.ProblemResponseOf(http.StatusBadGateway, "flow failed to take the words; try again with the same key.", tellProblemFlowFailed),
		),
		speedhttp.ExportTool(speedhttp.Tool{
			Servers: []string{mcpServer},
			Description: "Say something to another session in the user's name. It answers at once, without waiting for a reply: " +
				"delivered (the session is running and got the words), handed-to-engine (it is not running and gets them when it " +
				"resumes) or ended (it cannot get them; reason says why). An answer arrives later in this conversation; query_get " +
				"with kind intake.tells and the returned id shows the words with every answer. Use a new key for new words; after " +
				"a failure, call again with the same key.",
			Idempotent: new(true),
		}),
	)
}

// tellHandler returns the handler of session_tell. The key, the target, the
// text and a target other than the caller's own session are checked before
// anything is read; a target that is a conversation's session is told by
// tellAssistant, any other by tellFlowTarget. A flow failure is a 502 whose
// detail leaves out flow's error, which the error returned still carries.
func tellHandler(d tellDeps) func(context.Context, Caller, tellIn) (tellOut, error) {
	return func(ctx context.Context, c Caller, in tellIn) (tellOut, error) {
		scoped, err := toolKey(c.Conversation, in.Key)
		if err != nil {
			return tellOut{}, err
		}
		target, err := ids.Parse[ids.SessionID](in.Session)
		switch {
		case err != nil:
			return tellOut{}, fmt.Errorf("%w: session: %w", ErrInvalidRequest, err)
		case strings.TrimSpace(in.Text) == "":
			return tellOut{}, fmt.Errorf("%w: text is blank", ErrInvalidRequest)
		case target == c.Session:
			return tellOut{}, fmt.Errorf("%w: session: %s is the caller's own session", ErrInvalidRequest, target)
		}
		assistant, err := tellTargetIsAssistant(ctx, d.DB, target)
		if err != nil {
			return tellOut{}, err
		}
		var tell Entry
		if assistant {
			tell, err = tellAssistant(ctx, d.DB, d.Dispatcher, d.Seq, tellAssistantRequest{
				From: c.Conversation, Key: in.Key, Target: target, Text: in.Text, At: d.Now(),
			})
		} else {
			tell, err = tellFlowTarget(ctx, d.DB, d.Flow, d.Seq, tellFlowRequest{
				From: c.Conversation, Run: c.Run, Key: in.Key, Target: target, Text: in.Text, At: d.Now(),
			})
		}
		if errors.Is(err, errTellFlowFailed) {
			return tellOut{}, fmt.Errorf("%w: %w", speedhttp.Fault{
				Status: http.StatusBadGateway, Type: tellProblemFlowFailed,
				Detail: fmt.Sprintf("flow failed to take the words for session %s; try again with the same key", target),
			}, err)
		}
		if err != nil {
			return tellOut{}, err
		}
		return tellOut{ID: string(scoped), Outcome: string(tell.Tell.Outcome), Reason: tell.Tell.Reason}, nil
	}
}

// tellTargetIsAssistant reports, read in a read-only transaction, whether a
// conversation of the tenant has target as its session.
func tellTargetIsAssistant(ctx context.Context, h *gorm.DB, target ids.SessionID) (bool, error) {
	var n int64
	err := dbtx.ReadOnly(ctx, h, nil, func(tx *gorm.DB) error {
		return tx.Model(&conversationRow{}).Where("session_id = ?", string(target)).Count(&n).Error
	})
	if err != nil {
		return false, fmt.Errorf("intake: classify session %s: %w", target, err)
	}
	return n > 0, nil
}

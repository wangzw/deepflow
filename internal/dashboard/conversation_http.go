package dashboard

import (
	"context"
	"errors"
	"fmt"
	nethttp "net/http"
	"reflect"

	"github.com/vislake/speed/pkg/http"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// conversationRoutes returns the four conversation routes for Routes.Add. It
// fails with the error of c.check. Every handler takes the tenant from the
// request's context and forwards it to the ports.
func conversationRoutes(c conversationConfig) ([]Route, error) {
	if err := c.check(); err != nil {
		return nil, err
	}
	h := conversationHandlers{c}

	create := http.NewOperation[createIn, CreatedConversation](
		OpConversationCreate, nethttp.MethodPost, PathConversations,
		"Create a conversation",
		"Registers a conversation, global when project is empty. A repeat of the same key returns the first conversation.",
		jsonRequest, conversationResponses[CreatedConversation]("The identifier of the conversation."),
		http.Public())
	earlier := http.NewOperation[earlierIn, EarlierEntries](
		OpConversationEarlier, nethttp.MethodGet, PathConversationMessages,
		"Read earlier entries of a conversation",
		"Returns the newest entries numbered below before, at most 50, ascending by number. before must be at least 1.",
		nil, conversationResponses[EarlierEntries]("The earlier entries.", nethttp.StatusNotFound),
		http.Public())
	say := http.NewOperation[sayIn, SaidEntry](
		OpConversationSay, nethttp.MethodPost, PathConversationMessages,
		"Say something in a conversation",
		"Registers the user's words as an entry. A repeat of the same key returns the first entry.",
		jsonRequest, conversationResponses[SaidEntry]("The registered user entry.", nethttp.StatusNotFound, nethttp.StatusConflict),
		http.Public())
	discard := http.NewOperation[discardIn, DiscardedConversation](
		OpConversationDiscard, nethttp.MethodPost, PathConversationDiscard,
		"Discard a conversation",
		"Discards the conversation and returns its state afterwards. A repeat of the same key returns the first result.",
		jsonRequest, conversationResponses[DiscardedConversation]("The state of the conversation.", nethttp.StatusNotFound),
		http.Public())

	return []Route{
		{Operation: create, Handler: create.Handle(h.create)},
		{Operation: earlier, Handler: earlier.Handle(h.earlier)},
		{Operation: say, Handler: say.Handle(h.say)},
		{Operation: discard, Handler: discard.Handle(h.discard)},
	}, nil
}

type createIn struct {
	Key     ids.IdempotencyKey `json:"key"`
	Project ids.ProjectID      `json:"project"`
}

type earlierIn struct {
	ID     string `path:"id"`
	Before int64  `query:"before"`
}

type sayIn struct {
	ID   string             `path:"id"`
	Key  ids.IdempotencyKey `json:"key"`
	Text string             `json:"text"`
}

type discardIn struct {
	ID  string             `path:"id"`
	Key ids.IdempotencyKey `json:"key"`
}

var jsonRequest = &http.RequestBody{MediaType: "application/json", Required: true}

// conversationResponses declares the 200 answer with body type Out, the 400
// of a request speed cannot parse, the 422 of an invalid request, and the
// extra statuses given.
func conversationResponses[Out any](ok string, extra ...int) []http.Response {
	rs := []http.Response{
		{Status: nethttp.StatusOK, Description: ok, Body: &http.Body{MediaType: "application/json", Structure: reflect.TypeFor[Out]()}},
		http.ProblemResponse(nethttp.StatusBadRequest, "The body or a parameter cannot be parsed."),
		http.ProblemResponseOf(nethttp.StatusUnprocessableEntity, "The request is invalid.", ProblemInvalidRequest),
	}
	for _, status := range extra {
		switch status {
		case nethttp.StatusNotFound:
			rs = append(rs, http.ProblemResponse(status, "The conversation does not exist."))
		case nethttp.StatusConflict:
			rs = append(rs, http.ProblemResponse(status, "The conversation is being or has been discarded."))
		}
	}
	return rs
}

type conversationHandlers struct{ c conversationConfig }

func (h conversationHandlers) create(ctx context.Context, in createIn) (CreatedConversation, error) {
	id, err := h.c.Conversations.Create(ctx, CreateRequest(in))
	if err != nil {
		return CreatedConversation{}, conversationFailure(err)
	}
	return CreatedConversation{ID: id}, nil
}

func (h conversationHandlers) earlier(ctx context.Context, in earlierIn) (EarlierEntries, error) {
	if in.Before < 1 {
		return EarlierEntries{}, invalidRequest("the parameter before must be at least 1")
	}
	conv, err := conversationParam(in.ID)
	if err != nil {
		return EarlierEntries{}, err
	}
	page, err := h.c.Conversations.ReadEntries(ctx, nil, conv, EntryRange{Before: EntryNo(in.Before), Limit: EarlierEntriesLimit})
	if err != nil {
		return EarlierEntries{}, conversationFailure(err)
	}
	entries, err := h.c.convertEntries(ctx, nil, page.Entries)
	if err != nil {
		return EarlierEntries{}, err
	}
	return EarlierEntries{Entries: entries, Earlier: page.Earlier}, nil
}

func (h conversationHandlers) say(ctx context.Context, in sayIn) (SaidEntry, error) {
	conv, err := conversationParam(in.ID)
	if err != nil {
		return SaidEntry{}, err
	}
	e, err := h.c.Conversations.Say(ctx, SayRequest{Conversation: conv, Key: in.Key, Text: in.Text})
	if err != nil {
		return SaidEntry{}, conversationFailure(err)
	}
	entries, err := h.c.convertEntries(ctx, nil, []Entry{e})
	if err != nil {
		return SaidEntry{}, err
	}
	return SaidEntry{Entry: entries[0]}, nil
}

func (h conversationHandlers) discard(ctx context.Context, in discardIn) (DiscardedConversation, error) {
	conv, err := conversationParam(in.ID)
	if err != nil {
		return DiscardedConversation{}, err
	}
	state, err := h.c.Conversations.Discard(ctx, conv, in.Key)
	if err != nil {
		return DiscardedConversation{}, conversationFailure(err)
	}
	return DiscardedConversation{State: state}, nil
}

func conversationParam(s string) (ids.ConversationID, error) {
	conv, err := ids.Parse[ids.ConversationID](s)
	if err != nil {
		return "", invalidRequest(fmt.Sprintf("the path parameter id is not an identifier: %v", err))
	}
	return conv, nil
}

func invalidRequest(detail string) error {
	return http.Fault{Status: nethttp.StatusUnprocessableEntity, Type: ProblemInvalidRequest, Detail: detail}
}

// conversationFailure turns the sentinels of Conversations into the problems
// the routes declare, with the error's text as detail. Any other error gets a
// fixed text, so speed answers 500 and logs none of the cause's text.
func conversationFailure(err error) error {
	for _, m := range []struct {
		sentinel error
		problem  string
	}{
		{ErrConversationNotFound, ProblemConversationNotFound},
		{ErrConversationDiscarded, ProblemConversationDiscarded},
		{ErrProjectNotRegistered, ProblemProjectNotRegistered},
		{ErrInvalidRequest, ProblemInvalidRequest},
	} {
		if errors.Is(err, m.sentinel) {
			status, _ := ProblemStatus(m.problem)
			return http.Fault{Status: status, Type: m.problem, Detail: err.Error()}
		}
	}
	return portFailure("conversations", err)
}

package core

import (
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
)

// Names returns the records the registration stage reads about in: the
// session a tell, a discard of a session or of a conversation and a retry of
// a session name, the action a retry names, the run an interrupt or a
// termination names, the run and session of a run outcome, a situation and
// the end of an assistant run, and the key of an action result with, for an
// action about a session, that session. An input that names nothing gives the
// empty scope. Only the lists Sessions, Runs and Actions are set.
func Names(in Input) Scope {
	var s Scope
	switch p := in.Payload.(type) {
	case ControlInput:
		switch c := p.Request.Control.(type) {
		case flow.TellSession:
			s.Sessions = append(s.Sessions, c.Session)
		case flow.DiscardSession:
			s.Sessions = append(s.Sessions, c.Session)
		case flow.DiscardConversation:
			s.Sessions = append(s.Sessions, c.Session)
		case flow.Retry:
			if c.Target.Session != "" {
				s.Sessions = append(s.Sessions, c.Target.Session)
			}
			if c.Target.Action != "" {
				s.Actions = append(s.Actions, c.Target.Action)
			}
		case flow.InterruptRun:
			s.Runs = append(s.Runs, c.Run)
		case flow.TerminateRun:
			s.Runs = append(s.Runs, c.Run)
		}
	case RunInput:
		s.Sessions, s.Runs = append(s.Sessions, p.Session), append(s.Runs, p.Run)
	case SituationInput:
		s.Sessions, s.Runs = append(s.Sessions, p.Session), append(s.Runs, p.Run)
	case AssistantInput:
		s.Sessions, s.Runs = append(s.Sessions, p.Session), append(s.Runs, p.Run)
	case ActionResultInput:
		s.Actions = append(s.Actions, p.Action.Key)
		if p.Action.Object.Kind == ObjectSession {
			s.Sessions = append(s.Sessions, ids.SessionID(p.Action.Object.ID))
		}
	}
	return s
}

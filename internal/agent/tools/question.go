package tools

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	speedhttp "github.com/vislake/speed/pkg/http"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// maxQuestionIDLen is the longest identifier a session may give a question:
// the session's identifier, a colon and it must fit the 255 bytes of a
// question ID.
const maxQuestionIDLen = 218

type askQuestionIn struct {
	ID   string `json:"id" description:"Your identifier for the question: at most 218 bytes, no blank or control character."`
	Text string `json:"text" description:"The question."`
	Task string `json:"task,omitempty" description:"The task whose architect is asked. An architect must give it; an engineer may leave it out."`
}

type askQuestionOut struct {
	Question agent.QuestionID `json:"question" description:"The recorded question's identifier."`
	Task     ids.ItemID       `json:"task" description:"The task whose architect is asked."`
	Project  ids.ProjectID    `json:"project" description:"The project of that task."`
	Repeated bool             `json:"repeated" description:"True when this question was already recorded."`
}

func askQuestionOperation() speedhttp.Operation[askQuestionIn, askQuestionOut] {
	return newOperation[askQuestionIn, askQuestionOut](
		IDAskQuestion,
		"Ask a task's architect a question",
		"Ask the architect of a task a question. The call returns once the question is recorded and does not wait "+
			"for the answer. An engineer asks the architect of its own task and may leave task out; an architect "+
			"names the task whose architect it asks, which may be in another project. id is your own identifier for "+
			"the question: submitting the same id, text and task again returns the recorded question with repeated "+
			"true, and the same id with another text or task is refused with 409. A 422 names what is invalid; a 404 "+
			"means the task does not exist.",
		"The question, your identifier for it and, for an architect, the task.",
		notFoundProblem("The named task does not exist."),
		speedhttp.ProblemResponseOf(http.StatusConflict, "The id was used for another question.", problemQuestionConflict),
	)
}

func askQuestion(d Deps) func(context.Context, agent.Caller, askQuestionIn) (askQuestionOut, error) {
	return func(ctx context.Context, c agent.Caller, in askQuestionIn) (askQuestionOut, error) {
		if _, err := ids.ParseKey(in.ID); err != nil {
			return askQuestionOut{}, fmt.Errorf("%w: id: %w", agent.ErrInvalidRequest, err)
		}
		if len(in.ID) > maxQuestionIDLen {
			return askQuestionOut{}, fmt.Errorf("%w: id: %d bytes, at most %d", agent.ErrInvalidRequest, len(in.ID), maxQuestionIDLen)
		}
		if strings.TrimSpace(in.Text) == "" {
			return askQuestionOut{}, fmt.Errorf("%w: text is blank", agent.ErrInvalidRequest)
		}
		qid, err := agent.ParseQuestionID(string(c.Session) + ":" + in.ID)
		if err != nil {
			return askQuestionOut{}, fmt.Errorf("id: with the session's identifier in front: %w", err)
		}
		task, err := questionTarget(ctx, d.Ledger, c, in.Task)
		if err != nil {
			return askQuestionOut{}, err
		}
		rec, repeated, err := d.Store.RecordQuestion(ctx, port.QuestionInput{
			ID:            qid,
			Run:           c.Run,
			Target:        task.ID,
			TargetProject: task.Project,
			Text:          in.Text,
		})
		if err != nil {
			return askQuestionOut{}, err
		}
		if repeated && (rec.Target != task.ID || rec.Text != in.Text) {
			return askQuestionOut{}, fmt.Errorf("%w: id %q was used for a question with another task or text", errQuestionConflict, in.ID)
		}
		return askQuestionOut{Question: rec.ID, Task: rec.Target, Project: rec.TargetProject, Repeated: repeated}, nil
	}
}

// questionTarget returns the task whose architect c asks: the task of its
// unit for an engineer, which named must be empty or equal to, and the task
// named for any other kind.
func questionTarget(ctx context.Context, l port.Ledger, c agent.Caller, named string) (port.ItemInfo, error) {
	if c.Kind == agent.KindEngineer {
		unit, err := l.Item(ctx, nil, c.Owner.Item)
		if err != nil {
			return port.ItemInfo{}, err
		}
		if unit.Task == "" {
			return port.ItemInfo{}, fmt.Errorf("tools: the engineer's unit %s has no task", c.Owner.Item)
		}
		if named != "" && named != string(unit.Task) {
			return port.ItemInfo{}, fmt.Errorf("%w: task: an engineer asks the architect of its own task %s", agent.ErrInvalidRequest, unit.Task)
		}
		return port.ItemInfo{ID: unit.Task, Kind: port.ItemTask, Project: unit.Project, Task: unit.Task}, nil
	}
	if named == "" {
		return port.ItemInfo{}, fmt.Errorf("%w: task is required", agent.ErrInvalidRequest)
	}
	id, err := ids.Parse[ids.ItemID](named)
	if err != nil {
		return port.ItemInfo{}, fmt.Errorf("%w: task: %w", agent.ErrInvalidRequest, err)
	}
	task, err := l.Item(ctx, nil, id)
	if err != nil {
		return port.ItemInfo{}, err
	}
	if task.Kind != port.ItemTask {
		return port.ItemInfo{}, fmt.Errorf("%w: task: item %s is a %s, not a task", agent.ErrInvalidRequest, id, task.Kind)
	}
	return task, nil
}

// Package results decides whether a result file a session returns is well
// formed: one JSON object of an allowed kind that meets the kind's schema and
// decodes into the kind's Go type.
package results

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
)

// Checked is a valid result.
type Checked struct {
	// Kind is the name of the result's kind.
	Kind string
	// Value is the result decoded into a pointer to the kind's Go type.
	Value kinds.Result
	// Replies are the replies the result carries.
	Replies []Reply
}

// Check decides whether data, the content of a result file, is a valid result
// of one of the allowed kinds. For an invalid result the error is an
// *InvalidError that lists every problem found; any other error is a defect
// of the caller or of a kind's schema. Safe for concurrent use.
func Check(allowed []string, data []byte) (Checked, error) {
	return registered.check(allowed, data)
}

func (c catalog) check(allowed []string, data []byte) (Checked, error) {
	if len(allowed) == 0 {
		return Checked{}, errors.New("results: no kind is allowed")
	}
	if len(data) > MaxResultBytes {
		return Checked{}, fileProblem(fmt.Sprintf("the result file is larger than %d bytes", MaxResultBytes))
	}
	doc, err := decodeJSON(data)
	if err != nil {
		return Checked{}, fileProblem(notJSON(err))
	}
	obj, ok := doc.(map[string]any)
	if !ok {
		return Checked{}, fileProblem("the result must be a JSON object, got " + typeOf(doc))
	}
	spec, invalidKind := c.kindOf(obj, allowed)
	if invalidKind != nil {
		return Checked{}, invalidKind
	}
	schema, err := compileSchema(spec.Schema)
	if err != nil {
		return Checked{}, fmt.Errorf("results: kind %s: %w", spec.Name, err)
	}
	var ps []problem
	schema.evaluate(obj, "", &ps)
	if len(ps) > 0 {
		return Checked{}, invalid(ps)
	}
	res, err := c.decode(data)
	if err != nil {
		var located *kinds.PointerError
		switch {
		case errors.As(err, &located):
			return Checked{}, invalid([]problem{{path: located.Pointer, keyword: "decode", message: located.Error()}})
		case errors.Is(err, kinds.ErrMalformed):
			return Checked{}, fileProblem(err.Error())
		default:
			return Checked{}, fmt.Errorf("results: kind %s: %w", spec.Name, err)
		}
	}
	return Checked{Kind: string(spec.Name), Value: res, Replies: res.ResultReplies()}, nil
}

func notJSON(err error) string {
	var syntax *json.SyntaxError
	switch {
	case errors.Is(err, io.EOF):
		return "the result file is empty"
	case errors.Is(err, errTrailingData):
		return "data follows the JSON value"
	case errors.As(err, &syntax):
		// Offset counts the bytes read up to the offending one, so it is that
		// byte's position counted from 1.
		return fmt.Sprintf("the result file is not valid JSON: %v (at byte %d)", err, syntax.Offset)
	default:
		return "the result file is not valid JSON: " + err.Error()
	}
}

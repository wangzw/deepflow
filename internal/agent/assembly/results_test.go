package assembly

import (
	"errors"
	"reflect"
	"testing"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/results"
)

// TestResultCheckAdapter checks a valid result, an invalid one's problems,
// a defect and expect.json.
func TestResultCheckAdapter(t *testing.T) {
	var c resultCheck
	allowed := []string{"assistant.reply"}
	valid := []byte(`{"kind":"assistant.reply","replies":[{"to":"user","text":"Done."}]}`)
	got, problems, err := c.Validate(allowed, valid)
	want := agent.Result{Kind: "assistant.reply", Replies: []agent.Reply{{To: "user", Text: "Done."}}, Raw: valid}
	if err != nil || problems != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("Validate(valid) = %+v, %q, %v; want %+v", got, problems, err, want)
	}

	invalid := []byte(`{"kind":"assistant.reply"}`)
	_, checkErr := results.Check(allowed, invalid)
	wantInvalid, ok := errors.AsType[*results.InvalidError](checkErr)
	if !ok {
		t.Fatalf("results.Check(invalid) error = %v", checkErr)
	}
	if got, problems, err := c.Validate(allowed, invalid); err != nil || got.Kind != "" || !reflect.DeepEqual(problems, wantInvalid.Reasons()) {
		t.Errorf("Validate(invalid) = %+v, %q, %v; want the problems %q", got, problems, err, wantInvalid.Reasons())
	}
	if _, problems, err := c.Validate(nil, valid); err == nil || problems != nil {
		t.Errorf("Validate with no kind allowed = %q, %v; want an error", problems, err)
	}

	if data, err := c.Expect([]string{"engineer.done", "engineer.blocked"}); err != nil || string(data) != `{"kinds":["engineer.done","engineer.blocked"]}` {
		t.Errorf("Expect = %s, %v", data, err)
	}
	if _, err := c.Expect(nil); err == nil {
		t.Error("Expect(nil) succeeded")
	}
}

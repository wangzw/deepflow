package receive

import (
	"encoding/json"
	"math"
	"strconv"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"

	"github.com/wangzw/deepflow/internal/base/money"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/queue"
)

// shortFieldLimit bounds model, tool name, tool use id, error class and
// executor in bytes.
const shortFieldLimit = 256

const bashTool = "Bash"

// attributes indexes the attributes of one record by key; the first value of a
// repeated key wins.
type attributes map[string]*commonpb.AnyValue

func indexAttributes(kvs []*commonpb.KeyValue) attributes {
	m := make(attributes, len(kvs))
	for _, kv := range kvs {
		if _, dup := m[kv.GetKey()]; !dup {
			m[kv.GetKey()] = kv.GetValue()
		}
	}
	return m
}

func (a attributes) strOK(key string) (string, bool) {
	v, ok := a[key].GetValue().(*commonpb.AnyValue_StringValue)
	if !ok {
		return "", false
	}
	return v.StringValue, true
}

func (a attributes) str(key string) string {
	s, _ := a.strOK(key)
	return s
}

// int reads an integer, an integral double or a decimal string.
func (a attributes) int(key string) (int64, bool) {
	switch v := a[key].GetValue().(type) {
	case *commonpb.AnyValue_IntValue:
		return v.IntValue, true
	case *commonpb.AnyValue_DoubleValue:
		f := v.DoubleValue
		if f != math.Trunc(f) || f < -(1<<63) || f >= 1<<63 {
			return 0, false
		}
		return int64(f), true
	case *commonpb.AnyValue_StringValue:
		n, err := strconv.ParseInt(v.StringValue, 10, 64)
		return n, err == nil
	}
	return 0, false
}

// count reads a non-negative integer; anything else is zero.
func (a attributes) count(key string) int64 {
	n, ok := a.int(key)
	if !ok || n < 0 {
		return 0
	}
	return n
}

// float reads a double, an integer or a decimal string.
func (a attributes) float(key string) (float64, bool) {
	switch v := a[key].GetValue().(type) {
	case *commonpb.AnyValue_DoubleValue:
		return v.DoubleValue, true
	case *commonpb.AnyValue_IntValue:
		return float64(v.IntValue), true
	case *commonpb.AnyValue_StringValue:
		f, err := strconv.ParseFloat(v.StringValue, 64)
		return f, err == nil
	}
	return 0, false
}

// result reads a boolean or the strings "true" and "false".
func (a attributes) result(key string) telemetry.Result {
	var ok, known bool
	switch v := a[key].GetValue().(type) {
	case *commonpb.AnyValue_BoolValue:
		ok, known = v.BoolValue, true
	case *commonpb.AnyValue_StringValue:
		switch v.StringValue {
		case "true":
			ok, known = true, true
		case "false":
			known = true
		}
	}
	switch {
	case !known:
		return telemetry.ResultUnknown
	case ok:
		return telemetry.ResultSuccess
	}
	return telemetry.ResultFailure
}

func shortText(s string) string {
	return telemetry.TruncateCommand(s, shortFieldLimit).Text
}

// fillEvent copies the whitelisted attributes of ev.Kind into ev.
func fillEvent(ev *queue.Event, attrs attributes, commandLimit int) {
	switch ev.Kind {
	case queue.KindAPIRequest:
		ev.Model = shortText(attrs.str("model"))
		ev.Tokens = telemetry.Tokens{
			Input:      attrs.count("input_tokens"),
			Output:     attrs.count("output_tokens"),
			CacheRead:  attrs.count("cache_read_tokens"),
			CacheWrite: attrs.count("cache_creation_tokens"),
		}
		if usd, ok := attrs.float("cost_usd"); ok && usd >= 0 {
			if micro, err := money.FromUSD(usd); err == nil {
				ev.CostMicroUSD = micro
			}
		}
		ev.DurationMs = attrs.count("duration_ms")
	case queue.KindAPIError:
		ev.Model = shortText(attrs.str("model"))
		ev.StatusCode = smallCount(attrs, "status_code")
		ev.Attempt = smallCount(attrs, "attempt")
	case queue.KindToolResult:
		ev.Tool = shortText(attrs.str("tool_name"))
		ev.ToolUseID = shortText(attrs.str("tool_use_id"))
		ev.Result = attrs.result("success")
		ev.DurationMs = attrs.count("duration_ms")
		ev.ErrorClass = shortText(attrs.str("error_type"))
		if attrs.str("tool_name") == bashTool {
			ev.Command = bashCommand(attrs.str("tool_parameters"), commandLimit)
		}
	}
}

func smallCount(attrs attributes, key string) int {
	n := attrs.count(key)
	if n > math.MaxInt32 {
		return 0
	}
	return int(n)
}

// bashCommand reads full_command from the JSON text of tool_parameters; it is
// nil when the text or the field is absent or unreadable.
func bashCommand(parameters string, limit int) *telemetry.CommandText {
	if parameters == "" {
		return nil
	}
	var p struct {
		FullCommand *string `json:"full_command"`
	}
	if err := json.Unmarshal([]byte(parameters), &p); err != nil || p.FullCommand == nil {
		return nil
	}
	c := telemetry.TruncateCommand(*p.FullCommand, limit)
	return &c
}

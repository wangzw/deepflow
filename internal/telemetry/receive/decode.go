package receive

import (
	"fmt"
	"math"
	"time"

	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/protobuf/proto"

	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/queue"
)

const (
	attrEventName      = "event.name"
	attrEventSequence  = "event.sequence"
	attrEventTimestamp = "event.timestamp"
	attrAgentID        = "agent_id"
)

// decoded is what a request body yields.
type decoded struct {
	// events are the whitelisted events with a valid sequence, in request order.
	events []queue.Event
	// noSequence counts whitelisted records dropped for a missing, negative or
	// unparsable sequence.
	noSequence int64
}

// decodeRequest decodes body as OTLP LogsData and keeps the whitelisted
// records. commandLimit bounds the kept text of a Bash command in bytes.
func decodeRequest(body []byte, commandLimit int) (decoded, error) {
	var data logspb.LogsData
	if err := proto.Unmarshal(body, &data); err != nil {
		return decoded{}, fmt.Errorf("receive: decode logs request: %w", err)
	}
	var out decoded
	for _, rl := range data.GetResourceLogs() {
		for _, sl := range rl.GetScopeLogs() {
			for _, rec := range sl.GetLogRecords() {
				attrs := indexAttributes(rec.GetAttributes())
				kind, ok := eventKind(attrs)
				if !ok {
					continue
				}
				seq, ok := attrs.int(attrEventSequence)
				if !ok || seq < 0 {
					out.noSequence++
					continue
				}
				ev := queue.Event{
					Sequence: seq,
					Kind:     kind,
					Time:     eventTime(rec, attrs),
					Executor: telemetry.Executor(shortText(attrs.str(attrAgentID))),
				}
				fillEvent(&ev, attrs, commandLimit)
				out.events = append(out.events, ev)
			}
		}
	}
	return out, nil
}

func eventKind(attrs attributes) (queue.EventKind, bool) {
	name, _ := attrs.strOK(attrEventName)
	switch k := queue.EventKind(name); k {
	case queue.KindAPIRequest, queue.KindAPIError, queue.KindToolResult:
		return k, true
	}
	return "", false
}

// eventTime prefers event.timestamp, then the record's own times.
func eventTime(rec *logspb.LogRecord, attrs attributes) time.Time {
	if s, ok := attrs.strOK(attrEventTimestamp); ok {
		if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
			return t.UTC()
		}
	}
	for _, ns := range []uint64{rec.GetTimeUnixNano(), rec.GetObservedTimeUnixNano()} {
		if ns != 0 && ns <= math.MaxInt64 {
			return time.Unix(0, int64(ns)).UTC()
		}
	}
	return time.Time{}
}

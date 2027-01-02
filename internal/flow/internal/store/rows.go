package store

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm/schema"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// The row types are the GORM models of the tables: each embeds its record, whose
// tags name the columns. A row converts to its record by its embedded field,
// except a delivery, whose reply is stored in flat columns, and an action
// sequence and a run record, whose object's columns are part of their
// primary keys.

type requirementRow struct {
	tenant.Model
	Requirement
}

func (requirementRow) TableName() string { return "flow_requirements" }

type grantRow struct {
	tenant.Model
	Grant
}

func (grantRow) TableName() string { return "flow_grants" }

type directiveRow struct {
	tenant.Model
	Directive
}

func (directiveRow) TableName() string { return "flow_directives" }

type reportRow struct {
	tenant.Model
	Report
}

func (reportRow) TableName() string { return "flow_reports" }

type policyRow struct {
	tenant.Model
	Policy
}

func (policyRow) TableName() string { return "flow_policies" }

type pauseRow struct {
	tenant.Model
	Pause
}

func (pauseRow) TableName() string { return "flow_project_pauses" }

type dispatchStopRow struct {
	tenant.Model
	DispatchStop
}

func (dispatchStopRow) TableName() string { return "flow_dispatch_stops" }

type positionRow struct {
	tenant.Model
	Position
}

func (positionRow) TableName() string { return "flow_positions" }

type inputRow struct {
	tenant.Model
	Input
}

func (inputRow) TableName() string { return "flow_inputs" }

type stallRow struct {
	tenant.Model
	Stall
}

func (stallRow) TableName() string { return "flow_stalls" }

type controlResultRow struct {
	tenant.Model
	ControlResult
}

func (controlResultRow) TableName() string { return "flow_control_results" }

type controlRecordRow struct {
	tenant.Model
	ControlRecord
}

func (controlRecordRow) TableName() string { return "flow_control_records" }

type actionRow struct {
	tenant.Model
	Action
}

func (actionRow) TableName() string { return "flow_actions" }

type actionSequenceRow struct {
	tenant.Model
	ProjectID  ids.ProjectID `gorm:"primaryKey"`
	ObjectKind string        `gorm:"primaryKey"`
	ObjectID   string        `gorm:"primaryKey"`
	Count      int
}

func (actionSequenceRow) TableName() string { return "flow_action_sequences" }

func (r actionSequenceRow) record() ActionSequence {
	return ActionSequence{Project: r.ProjectID, Object: Object{Kind: r.ObjectKind, ID: r.ObjectID}, Count: r.Count}
}

type runRecordRow struct {
	tenant.Model
	ProjectID      ids.ProjectID `gorm:"primaryKey"`
	ObjectKind     string        `gorm:"primaryKey"`
	ObjectID       string        `gorm:"primaryKey"`
	SessionKind    string        `gorm:"primaryKey"`
	RunID          ids.RunID
	ProcessedRunID ids.RunID
	RecordedAt     time.Time
}

func (runRecordRow) TableName() string { return "flow_run_records" }

func (r runRecordRow) record() RunRecord {
	return RunRecord{
		Project: r.ProjectID, Object: Object{Kind: r.ObjectKind, ID: r.ObjectID}, Role: r.SessionKind,
		Run: r.RunID, Processed: r.ProcessedRunID, RecordedAt: r.RecordedAt,
	}
}

type timerRow struct {
	tenant.Model
	Timer
}

func (timerRow) TableName() string { return "flow_timers" }

type queueItemRow struct {
	tenant.Model
	QueueItem
}

func (queueItemRow) TableName() string { return "flow_queue_items" }

type deliveryRow struct {
	tenant.Model
	Delivery
	ReplyText string
	ReplyBy   string
	ReplyRun  ids.RunID
	// ReplyAt is NULL exactly when the delivery has no reply.
	ReplyAt       *time.Time
	ReplyPosition int64
}

func (deliveryRow) TableName() string { return "flow_deliveries" }

func newDeliveryRow(d Delivery) deliveryRow {
	r := deliveryRow{Delivery: d}
	if p := d.Reply; p != nil {
		at := p.At
		r.ReplyText, r.ReplyBy, r.ReplyRun, r.ReplyAt, r.ReplyPosition = p.Text, p.By, p.Run, &at, p.Position
	}
	return r
}

func (r deliveryRow) record() Delivery {
	d := r.Delivery
	if r.ReplyAt != nil {
		d.Reply = &Reply{Text: r.ReplyText, By: r.ReplyBy, Run: r.ReplyRun, At: *r.ReplyAt, Position: r.ReplyPosition}
	}
	return d
}

type planBatchRow struct {
	tenant.Model
	PlanBatch
}

func (planBatchRow) TableName() string { return "flow_plan_batches" }

type batchMemberRow struct {
	tenant.Model
	ProjectID ids.ProjectID `gorm:"primaryKey"`
	BatchNo   int64         `gorm:"primaryKey"`
	BatchMember
}

func (batchMemberRow) TableName() string { return "flow_plan_batch_members" }

type dispatchEntryRow struct {
	tenant.Model
	DispatchEntry
}

func (dispatchEntryRow) TableName() string { return "flow_dispatch_queue" }

type dispatcherRunRow struct {
	tenant.Model
	DispatcherRun
}

func (dispatcherRunRow) TableName() string { return "flow_dispatcher_runs" }

type branchFaultRow struct {
	tenant.Model
	BranchFault
}

func (branchFaultRow) TableName() string { return "flow_branch_faults" }

type trainUnitRow struct {
	tenant.Model
	TrainUnit
}

func (trainUnitRow) TableName() string { return "flow_train_units" }

type trainReportRow struct {
	tenant.Model
	TrainReport
}

func (trainReportRow) TableName() string { return "flow_train_reports" }

type worktreeRow struct {
	tenant.Model
	Worktree
}

func (worktreeRow) TableName() string { return "flow_worktrees" }

type unitRecordRow struct {
	tenant.Model
	UnitRecord
}

func (unitRecordRow) TableName() string { return "flow_unit_records" }

type taskRecordRow struct {
	tenant.Model
	TaskRecord
}

func (taskRecordRow) TableName() string { return "flow_task_records" }

type holdMarkRow struct {
	tenant.Model
	HoldMark
}

func (holdMarkRow) TableName() string { return "flow_hold_marks" }

// jsonSerializer is the serializer the records' tag serializer:flowjson names.
// It stores a list, a struct pointer or a json.RawMessage as JSON text, a
// json.RawMessage byte for byte, and a nil or empty value as NULL; NULL and an
// empty list read back nil.
type jsonSerializer struct{}

func init() {
	schema.RegisterSerializer("flowjson", jsonSerializer{})
}

func (jsonSerializer) Value(_ context.Context, _ *schema.Field, _ reflect.Value, v any) (any, error) {
	rv := reflect.ValueOf(v)
	switch {
	case !rv.IsValid(), rv.Kind() == reflect.Slice && rv.Len() == 0, rv.Kind() == reflect.Pointer && rv.IsNil():
		return nil, nil
	case rv.Type() == reflect.TypeFor[json.RawMessage]():
		return string(rv.Bytes()), nil
	}
	text, err := json.Marshal(v)
	return string(text), err
}

func (jsonSerializer) Scan(ctx context.Context, field *schema.Field, dst reflect.Value, dbValue any) error {
	out := reflect.New(field.FieldType).Elem()
	var text []byte
	switch v := dbValue.(type) {
	case nil:
	case string:
		text = []byte(v)
	case []byte:
		text = append([]byte(nil), v...)
	default:
		return fmt.Errorf("flow store: column %s holds %T, not JSON text", field.DBName, dbValue)
	}
	switch {
	case len(text) == 0:
	case field.FieldType == reflect.TypeFor[json.RawMessage]():
		out.SetBytes(text)
	default:
		if err := json.Unmarshal(text, out.Addr().Interface()); err != nil {
			return fmt.Errorf("flow store: column %s: %w", field.DBName, err)
		}
		if out.Kind() == reflect.Slice && out.Len() == 0 {
			out.SetZero()
		}
	}
	field.ReflectValueOf(ctx, dst).Set(out)
	return nil
}

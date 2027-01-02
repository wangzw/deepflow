package store

import (
	"errors"
	"reflect"
	"slices"
	"testing"
)

// repositoryReads and repositoryWrites list the methods of Repository by kind.
// A method added to Repository fails the test until it is listed.
var (
	repositoryReads = []string{
		"Requirements", "Grants", "Directives", "Reports", "Policies", "Pauses", "DispatchStops",
		"Positions", "Inputs", "Input", "Stalls", "ControlResult", "ControlResultsAfter", "ControlResults", "ControlPosition",
		"ControlRecordsAfter", "ControlRecordTail", "LastControlRecord",
		"Action", "Actions", "ActionSequences", "RunRecords", "Timers", "NextTimer",
		"QueueItems", "Deliveries", "RepliesAfter", "ReplyPosition",
		"PlanBatches", "DispatchEntries", "DispatcherRuns", "BranchFaults", "TrainUnits", "TrainReports", "Worktrees", "UnitRecords", "HoldMarks",
		"TaskRecords", "UrgentUnits",
	}
	repositoryWrites = []string{
		"AddRequirement", "WithdrawRequirement", "AddGrant", "RevokeGrant", "AddDirective", "DeleteDirective",
		"PutReport", "PutPolicy", "StartPause", "EndPause", "StartDispatchStop", "PutDispatchStop",
		"SetPosition", "AddInput", "AddStall", "ClearStall", "AddControlResult", "PutControlResult", "PruneControlResults", "AddControlRecord",
		"AddAction", "PutAction", "PruneActions", "BumpActionSequence", "PutRunRecord", "PutTimer", "DeleteTimer",
		"AddQueueItem", "PutQueueItem", "PutDelivery",
		"AddPlanBatch", "PutPlanBatch", "AddDispatchEntry", "PutDispatchEntry", "PutDispatcherRun", "PutBranchFault",
		"PutTrainUnit", "PutTrainReport", "PutWorktree", "PutUnitRecord", "PutHoldMark", "DeleteUnitRecords",
		"DeleteHoldMark", "DeleteBranchFault", "PutTaskRecord", "DeleteTaskRecord",
	}
	repositoryOthers = []string{"Transact", "ChangeSeq", "WaitChange"}
)

func TestEveryWriteNeedsTransact(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	var repo Repository = s

	rt := reflect.TypeOf(&repo).Elem()
	var listed []string
	for _, l := range [][]string{repositoryReads, repositoryWrites, repositoryOthers} {
		listed = append(listed, l...)
	}
	var have []string
	for i := range rt.NumMethod() {
		have = append(have, rt.Method(i).Name)
	}
	slices.Sort(listed)
	slices.Sort(have)
	if !slices.Equal(listed, have) {
		t.Fatalf("the listed methods %v differ from Repository's %v", listed, have)
	}

	target := reflect.ValueOf(repo)
	for _, name := range repositoryWrites {
		m := target.MethodByName(name)
		args := []reflect.Value{reflect.ValueOf(tn.first), reflect.ValueOf(tn.db)}
		for i := len(args); i < m.Type().NumIn(); i++ {
			args = append(args, reflect.Zero(m.Type().In(i)))
		}
		out := m.Call(args)
		err, _ := out[len(out)-1].Interface().(error)
		if !errors.Is(err, ErrOutsideTransact) {
			t.Errorf("%s with a plain tenant context: %v; want ErrOutsideTransact", name, err)
		}
	}
	if got := s.ChangeSeq(); got != 0 {
		t.Errorf("ChangeSeq = %d after the refused writes, want 0", got)
	}
}

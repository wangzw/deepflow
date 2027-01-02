package flowe2e_test

import "testing"

// TestRigDatabasesShareNoWrites checks that a write through one rig shows in
// no other rig, although every rig starts from a copy of one template
// database: a table created in the first rig is absent from a rig made
// before the write and from one made after it.
func TestRigDatabasesShareNoWrites(t *testing.T) {
	before, first, after := newRig(t), newRig(t), newRig(t)
	if err := first.DB.Exec("CREATE TABLE rig_copy_probe (id INTEGER)").Error; err != nil {
		t.Fatalf("writing to the first rig: %v", err)
	}
	has := func(r rig) int64 {
		t.Helper()
		var n int64
		if err := r.DB.Raw("SELECT COUNT(*) FROM sqlite_master WHERE name = 'rig_copy_probe'").Scan(&n).Error; err != nil {
			t.Fatalf("reading the schema: %v", err)
		}
		return n
	}
	if got := has(first); got != 1 {
		t.Fatalf("probe tables in the rig written to: %d, want 1", got)
	}
	if got := has(before); got != 0 {
		t.Errorf("probe tables in a rig made before the write: %d, want 0", got)
	}
	if got := has(after); got != 0 {
		t.Errorf("probe tables in a rig made after the write: %d, want 0", got)
	}
}

// TestRigsMigrateOncePerBinary checks that two rigs of one test binary run the
// migrations once between them: the first rig builds the template database
// and the second starts from a copy of it.
func TestRigsMigrateOncePerBinary(t *testing.T) {
	newRig(t)
	newRig(t)
	if got := migrationRuns.Load(); got != 1 {
		t.Fatalf("migration runs in this test binary after two rigs: %d, want 1", got)
	}
}

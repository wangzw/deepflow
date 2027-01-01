package brief

import "testing"

func TestSnapshotDecision(t *testing.T) {
	tests := []struct {
		name       string
		transcript bool
		recorded   string
		wantOff    bool
		wantRecord bool
	}{
		{"no transcript, nothing recorded", false, "", false, true},
		{"no transcript, equal version", false, "v1", false, true},
		{"no transcript, different version", false, "v0", false, true},
		{"transcript, equal version", true, "v1", false, false},
		{"transcript, different version", true, "v0", true, false},
		{"transcript, nothing recorded", true, "", true, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			off, record := Snapshot(tt.transcript, tt.recorded, "v1")
			if off != tt.wantOff || record != tt.wantRecord {
				t.Fatalf("Snapshot(%v, %q, v1) = (%v, %v), want (%v, %v)",
					tt.transcript, tt.recorded, off, record, tt.wantOff, tt.wantRecord)
			}
		})
	}
}

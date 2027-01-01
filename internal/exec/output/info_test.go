package output

import (
	"reflect"
	"testing"
)

func TestInfoGaps(t *testing.T) {
	s := newTestStore(t)
	gappedStream(t, s, testKey)
	info, err := s.Info(testKey)
	if err != nil {
		t.Fatal(err)
	}
	want := Info{End: 60, Gaps: []Gap{{20, 30}, {35, 50}}}
	if !reflect.DeepEqual(info, want) {
		t.Errorf("got %+v, want %+v", info, want)
	}

	lead := Key{Tenant: "acme", Command: "cmd-2", Stream: "stdout"}
	w, err := s.Writer(lead)
	if err != nil {
		t.Fatal(err)
	}
	if err = w.Append(1000, []byte("x")); err != nil {
		t.Fatal(err)
	}
	want = Info{End: 1001, Gaps: []Gap{{0, 1000}}}
	if info, err = s.Info(lead); err != nil || !reflect.DeepEqual(info, want) {
		t.Errorf("live: got %+v, %v, want %+v", info, err, want)
	}
	if err = w.Finish(); err != nil {
		t.Fatal(err)
	}
	want.Finished = true
	if info, err = s.Info(lead); err != nil || !reflect.DeepEqual(info, want) {
		t.Errorf("finished: got %+v, %v, want %+v", info, err, want)
	}
	_ = w.Close()
	want.Finished = false
	if info, err = s.Info(lead); err != nil || !reflect.DeepEqual(info, want) {
		t.Errorf("scanned: got %+v, %v, want %+v", info, err, want)
	}

	empty := Key{Tenant: "acme", Command: "cmd-3", Stream: "stdout"}
	w, err = s.Writer(empty)
	if err != nil {
		t.Fatal(err)
	}
	_ = w.Close()
	if info, err = s.Info(empty); err != nil || info.End != 0 || info.Gaps != nil {
		t.Errorf("empty: got %+v, %v", info, err)
	}
}

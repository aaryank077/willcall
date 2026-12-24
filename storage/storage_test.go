package storage

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/aaryank077/willcall/raft"
)

func open(t *testing.T, dir string) (*Store, State) {
	t.Helper()
	d, err := OpenDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	s, st, err := Open(d)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s, st
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func entry(i, term uint64, data string) raft.Entry {
	return raft.Entry{Index: i, Term: term, Data: []byte(data)}
}

func TestReopen(t *testing.T) {
	dir := t.TempDir()
	s, st := open(t, dir)
	if !reflect.DeepEqual(st, State{}) {
		t.Fatalf("new directory holds %+v", st)
	}
	must(t, s.Save(&raft.HardState{Term: 1, Vote: 2}, []raft.Entry{entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 1, "c")}))
	must(t, s.Save(&raft.HardState{Term: 2}, []raft.Entry{entry(2, 2, "B")})) // replaces 2 and 3
	must(t, s.Save(nil, []raft.Entry{entry(3, 2, "C")}))

	s, st = open(t, dir)
	want := State{HardState: raft.HardState{Term: 2}, Entries: []raft.Entry{entry(1, 1, "a"), entry(2, 2, "B"), entry(3, 2, "C")}}
	if !reflect.DeepEqual(st, want) {
		t.Fatalf("got %+v, want %+v", st, want)
	}

	want = State{want.HardState, raft.Snapshot(entry(2, 2, "state")), want.Entries[2:]}
	must(t, s.SaveSnapshot(want))
	must(t, s.Save(nil, []raft.Entry{entry(4, 2, "d")}))
	want.Entries = append(want.Entries[:1:1], entry(4, 2, "d"))
	if _, st = open(t, dir); !reflect.DeepEqual(st, want) {
		t.Fatalf("got %+v, want %+v", st, want)
	}
}

// Cutting the log anywhere inside its last frame must lose that frame only.
func TestTornTail(t *testing.T) {
	dir := t.TempDir()
	s, _ := open(t, dir)
	must(t, s.Save(nil, []raft.Entry{entry(1, 1, "kept")}))
	wal := filepath.Join(dir, walName)
	before, err := os.ReadFile(wal)
	must(t, err)
	must(t, s.Save(nil, []raft.Entry{entry(2, 1, "torn")}))
	whole, err := os.ReadFile(wal)
	must(t, err)

	for size := len(before); size < len(whole); size++ {
		must(t, os.WriteFile(wal, whole[:size], 0o644))
		s, st := open(t, dir)
		if len(st.Entries) != 1 {
			t.Fatalf("cut to %d bytes: %d entries", size, len(st.Entries))
		}
		must(t, s.Save(nil, []raft.Entry{entry(2, 1, "again")}))
		if _, st = open(t, dir); len(st.Entries) != 2 || string(st.Entries[1].Data) != "again" {
			t.Fatalf("cut to %d bytes, then appended: %+v", size, st.Entries)
		}
	}
}

// Damage with intact frames after it is not a torn write. Dropping the rest
// would forget promises, so Open must refuse.
func TestDamageInTheMiddle(t *testing.T) {
	dir := t.TempDir()
	s, _ := open(t, dir)
	must(t, s.Save(nil, []raft.Entry{entry(1, 1, "first")}))
	at, err := os.Stat(filepath.Join(dir, walName))
	must(t, err)
	must(t, s.Save(nil, []raft.Entry{entry(2, 1, "second")}))
	must(t, s.Save(nil, []raft.Entry{entry(3, 1, "third")}))
	b, err := os.ReadFile(filepath.Join(dir, walName))
	must(t, err)
	for i := range headerSize + 4 { // header and payload alike
		bad := append([]byte(nil), b...)
		bad[at.Size()+int64(i)] ^= 0xFF
		must(t, os.WriteFile(filepath.Join(dir, walName), bad, 0o644))
		if _, _, err := Open(Dir(dir)); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("byte %d damaged: got %v", i, err)
		}
	}
}

// The simulator found this one: after a crash between saving a snapshot and
// rewriting the log, new entries went after the old log and left a gap that
// made the next start fail.
func TestCrashBetweenSnapshotAndLog(t *testing.T) {
	for _, snapTerm := range []uint64{1, 2} { // the old log agrees, or does not
		dir := t.TempDir()
		s, _ := open(t, dir)
		must(t, s.Save(nil, []raft.Entry{entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 1, "c")}))
		old, err := os.ReadFile(filepath.Join(dir, walName))
		must(t, err)
		must(t, s.SaveSnapshot(State{Snapshot: raft.Snapshot(entry(2, snapTerm, "state"))}))
		must(t, os.WriteFile(filepath.Join(dir, walName), old, 0o644))

		s, st := open(t, dir)
		if snapTerm == 1 && len(st.Entries) != 1 || snapTerm == 2 && len(st.Entries) != 0 {
			t.Fatalf("snapshot term %d: kept %+v", snapTerm, st.Entries)
		}
		must(t, s.Save(nil, []raft.Entry{entry(3, 3, "new")}))
		if _, st = open(t, dir); len(st.Entries) != 1 || st.Entries[0].Term != 3 {
			t.Fatalf("snapshot term %d: after reopening %+v", snapTerm, st.Entries)
		}
	}
}

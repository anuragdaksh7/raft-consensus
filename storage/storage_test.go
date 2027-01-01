package storage

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"raft/raft"
)

func open(t *testing.T, dir string) (*Store, raft.HardState, []raft.Entry) {
	t.Helper()
	s, hard, log, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s, hard, log
}

func save(t *testing.T, s *Store, hard *raft.HardState, entries ...raft.Entry) {
	t.Helper()
	if err := s.Save(hard, entries); err != nil {
		t.Fatal(err)
	}
}

func entry(index, term uint64, command string) raft.Entry {
	return raft.Entry{Index: index, Term: term, Command: []byte(command)}
}

func check(t *testing.T, dir string, wantHard raft.HardState, want ...raft.Entry) {
	t.Helper()
	_, hard, log := open(t, dir)
	if hard != wantHard {
		t.Fatalf("hard state = %+v, want %+v", hard, wantHard)
	}
	if len(log) != len(want) || (len(want) > 0 && !reflect.DeepEqual(log, want)) {
		t.Fatalf("log = %+v, want %+v", log, want)
	}
}

func TestEmptyDirectory(t *testing.T) {
	check(t, t.TempDir(), raft.HardState{})
}

func TestSaveAndReopen(t *testing.T) {
	dir := t.TempDir()
	s, _, _ := open(t, dir)
	hard := raft.HardState{Term: 2, VotedFor: 3}
	save(t, s, &hard, entry(1, 1, "a"))
	save(t, s, nil, entry(2, 2, "b")) // nil keeps the hard state
	s.Close()
	check(t, dir, hard, entry(1, 1, "a"), entry(2, 2, "b"))
}

func TestEntriesReplaceSuffix(t *testing.T) {
	dir := t.TempDir()
	s, _, _ := open(t, dir)
	save(t, s, nil, entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 1, "c"))
	save(t, s, nil, entry(2, 2, "x"))
	s.Close()
	check(t, dir, raft.HardState{}, entry(1, 1, "a"), entry(2, 2, "x"))
}

// A crash can leave any prefix of the last record on disk.
func TestTornLastRecord(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wal")
	s, _, _ := open(t, dir)
	first := raft.HardState{Term: 1, VotedFor: 1}
	save(t, s, &first, entry(1, 1, "a"))
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	save(t, s, &raft.HardState{Term: 2, VotedFor: 2}, entry(2, 2, "b"))
	s.Close()
	full, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	for size := len(before) + 1; size < len(full); size++ {
		if err := os.WriteFile(path, full[:size], 0o600); err != nil {
			t.Fatal(err)
		}
		check(t, dir, first, entry(1, 1, "a"))

		// The damaged tail must be gone, or this record lands after it.
		s, _, _ := open(t, dir)
		save(t, s, nil, entry(2, 3, "c"))
		s.Close()
		check(t, dir, first, entry(1, 1, "a"), entry(2, 3, "c"))
	}
}

func TestDamageBeforeTheEndIsAnError(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wal")
	s, _, _ := open(t, dir)
	save(t, s, nil, entry(1, 1, "a"))
	save(t, s, nil, entry(2, 1, "b"))
	s.Close()

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[8] ^= 0xff // first byte of the first payload
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if s, _, _, err := Open(dir); err == nil {
		s.Close()
		t.Fatal("expected an error for a damaged record")
	}
}

func TestSnapshotReplacesEntries(t *testing.T) {
	dir := t.TempDir()
	s, _, _ := open(t, dir)
	hard := raft.HardState{Term: 1, VotedFor: 2}
	save(t, s, &hard, entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 1, "c"))
	snap := raft.Snapshot{Index: 2, Term: 1, Data: []byte("state")}
	if err := s.SaveSnapshot(snap); err != nil {
		t.Fatal(err)
	}
	save(t, s, nil, entry(4, 1, "d"))
	s.Close()

	check(t, dir, hard, entry(3, 1, "c"), entry(4, 1, "d"))
	s, _, _ = open(t, dir)
	if got := s.Snapshot(); !reflect.DeepEqual(got, snap) {
		t.Fatalf("snapshot = %+v, want %+v", got, snap)
	}
}

func TestSnapshotFromAnotherHistoryDropsLog(t *testing.T) {
	dir := t.TempDir()
	s, _, _ := open(t, dir)
	save(t, s, nil, entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 1, "c"))
	if err := s.SaveSnapshot(raft.Snapshot{Index: 2, Term: 2}); err != nil {
		t.Fatal(err)
	}
	s.Close()
	check(t, dir, raft.HardState{})
}

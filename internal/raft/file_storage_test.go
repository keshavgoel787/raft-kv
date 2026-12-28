package raft

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestFileStorageRoundTrip(t *testing.T) {
	dir := t.TempDir()
	s, err := NewFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, err := s.Load(); ok || err != nil {
		t.Fatalf("empty dir: ok=%v err=%v, want nothing saved and no error", ok, err)
	}

	want := PersistentState{Term: 7, VotedFor: 2, Log: []LogEntry{
		{Term: 1}, // a leader no-op: empty command
		{Term: 3, Command: []byte("put k=v")},
	}}
	if err := s.Save(PersistentState{Term: 1, VotedFor: -1}); err != nil {
		t.Fatal(err)
	}
	if err := s.Save(want); err != nil { // the second save replaces the first
		t.Fatal(err)
	}

	// A new FileStorage on the same dir, as after a restart.
	s2, err := NewFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err := s2.Load()
	if err != nil || !ok {
		t.Fatalf("load: ok=%v err=%v", ok, err)
	}
	if got.Term != want.Term || got.VotedFor != want.VotedFor || len(got.Log) != 2 ||
		got.Log[0].Term != 1 || len(got.Log[0].Command) != 0 ||
		!reflect.DeepEqual(got.Log[1], want.Log[1]) {
		t.Fatalf("loaded %+v, want %+v", got, want)
	}

	// Only the state file is left: no temp files pile up.
	entries, _ := os.ReadDir(dir)
	if len(entries) != 1 {
		t.Fatalf("dir has %d files, want 1: %v", len(entries), entries)
	}
}

// A damaged file must be an error, never "nothing saved": starting fresh
// would forget the node's vote and term.
func TestFileStorageDetectsCorruption(t *testing.T) {
	dir := t.TempDir()
	s, _ := NewFileStorage(dir)
	if err := s.Save(PersistentState{Term: 4, VotedFor: 1, Log: []LogEntry{{Term: 4, Command: []byte("put k=v")}}}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, stateFileName)
	data, _ := os.ReadFile(path)
	at := bytes.Index(data, []byte("k=v")) + 2

	for name, damaged := range map[string][]byte{
		// The nasty case: still decodes fine, just to the wrong value.
		"value changed": func() []byte { d := bytes.Clone(data); d[at] = 'w'; return d }(),
		"truncated":     data[:len(data)/2],
		"empty":         {},
	} {
		if err := os.WriteFile(path, damaged, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, _, err := s.Load(); err == nil {
			t.Errorf("%s: Load succeeded on a damaged file", name)
		}
	}
}

// The whole cluster restarts from files on disk.
func TestWholeClusterRestartFromDisk(t *testing.T) {
	const n = 3
	dirs := make([]string, n)
	for i := range dirs {
		dirs[i] = t.TempDir()
	}
	c := newClusterWithStorage(t, n, func(i int) Storage {
		s, err := NewFileStorage(dirs[i])
		if err != nil {
			t.Fatal(err)
		}
		return s
	})
	first := c.one("on-disk", n)
	for id := range n {
		c.crash(id)
	}
	for id := range n {
		c.restart(id)
	}
	c.one("after", n)
	if count, cmd := c.nCommitted(first); count != n || cmd != "on-disk" {
		t.Fatalf("index %d after restart: %d nodes applied %q", first, count, cmd)
	}
}

// How long one Save takes as the log grows: each Save rewrites the whole
// log and waits for the disk.
func BenchmarkFileStorageSave(b *testing.B) {
	for _, entries := range []int{10, 1_000, 10_000} {
		b.Run(fmt.Sprintf("entries=%d", entries), func(b *testing.B) {
			s, err := NewFileStorage(b.TempDir())
			if err != nil {
				b.Fatal(err)
			}
			state := PersistentState{Term: 1, VotedFor: 0}
			for range entries {
				state.Log = append(state.Log, LogEntry{Term: 1, Command: []byte(`{"id":12345,"op":"put","key":"c1-1234","value":"value"}`)})
			}
			for b.Loop() {
				if err := s.Save(state); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

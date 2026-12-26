package raft

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
)

const (
	stateFileName = "raft-state"
	stateMagic    = "RKV1" // file format version
	headerLen     = len(stateMagic) + 4
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// FileStorage keeps a node's state in one file:
//
//	"RKV1" | CRC-32C of payload (4 bytes, big-endian) | gob-encoded PersistentState
//
// Each Save rewrites the whole file, crash-safely: write a temp file, fsync
// it, rename it over the old one, fsync the directory. A crash at any point
// leaves either the old state or the new one, never a mix. Rewriting the
// whole log on every save is O(log size); fine until the benchmarks say not.
type FileStorage struct {
	mu  sync.Mutex
	dir string
}

// NewFileStorage uses dir, creating it if needed. Temp files left by a crash
// in the middle of a save are removed.
func NewFileStorage(dir string) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	stale, _ := filepath.Glob(filepath.Join(dir, stateFileName+".tmp-*"))
	for _, f := range stale {
		os.Remove(f)
	}
	return &FileStorage{dir: dir}, nil
}

func (s *FileStorage) Save(state PersistentState) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	var payload bytes.Buffer
	if err := gob.NewEncoder(&payload).Encode(state); err != nil {
		return err
	}
	buf := make([]byte, headerLen, headerLen+payload.Len())
	copy(buf, stateMagic)
	binary.BigEndian.PutUint32(buf[len(stateMagic):], crc32.Checksum(payload.Bytes(), crcTable))
	buf = append(buf, payload.Bytes()...)

	// 1. Write a temp file in the same directory (rename is only atomic
	// within one filesystem). A crash here leaves the real file untouched.
	tmp, err := os.CreateTemp(s.dir, stateFileName+".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name()) // no-op once renamed
	if _, err := tmp.Write(buf); err != nil {
		tmp.Close()
		return err
	}
	// 2. Flush it to disk: until now the bytes may only be in the page cache.
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	// 3. Atomically replace the old file: readers see old or new, never a mix.
	final := filepath.Join(s.dir, stateFileName)
	if err := os.Rename(tmp.Name(), final); err != nil {
		return err
	}
	// 4. The rename changed the directory; flush that too, or a power cut
	// could bring back the old directory entry.
	return syncDir(s.dir)
}

func (s *FileStorage) Load() (PersistentState, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	data, err := os.ReadFile(filepath.Join(s.dir, stateFileName))
	if errors.Is(err, fs.ErrNotExist) {
		return PersistentState{}, false, nil // a brand-new node
	}
	if err != nil {
		return PersistentState{}, false, err
	}
	// From here on, anything unexpected is an error. Treating a damaged file
	// as "nothing saved" would make the node forget its vote.
	if len(data) < headerLen || string(data[:len(stateMagic)]) != stateMagic {
		return PersistentState{}, false, fmt.Errorf("raft: %s is not a state file or is truncated", s.dir)
	}
	payload := data[headerLen:]
	if binary.BigEndian.Uint32(data[len(stateMagic):]) != crc32.Checksum(payload, crcTable) {
		return PersistentState{}, false, fmt.Errorf("raft: state file in %s is corrupt (checksum mismatch)", s.dir)
	}
	var state PersistentState
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&state); err != nil {
		return PersistentState{}, false, fmt.Errorf("raft: decoding state in %s: %w", s.dir, err)
	}
	return state, true, nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// Package storage keeps Raft state on disk.
package storage

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"

	"raft/raft"
)

// Store keeps Raft state in a write-ahead log, the file "wal" in its directory.
//
// The file is a sequence of records, one per save:
//
//	length   uint32, big endian: size of the payload
//	checksum uint32, big endian: CRC-32 (IEEE) of the payload
//	payload  JSON
//
// Saving a snapshot rewrites the file without the entries it covers.
type Store struct {
	dir   string
	f     *os.File
	state state
}

// state is what the records add up to.
type state struct {
	hard raft.HardState
	snap raft.Snapshot
	log  []raft.Entry // entries after snap.Index
}

type record struct {
	Hard     *raft.HardState
	Snapshot *raft.Snapshot `json:",omitempty"`
	Entries  []raft.Entry
}

func (s *state) apply(r record) error {
	if r.Hard != nil {
		s.hard = *r.Hard
	}
	if snap := r.Snapshot; snap != nil {
		// Keep later entries only if the log agrees with the snapshot.
		var rest []raft.Entry
		if i := int(snap.Index) - int(s.snap.Index); i > 0 && i <= len(s.log) && s.log[i-1].Term == snap.Term {
			rest = append(rest, s.log[i:]...)
		}
		s.snap, s.log = *snap, rest
	}
	if len(r.Entries) > 0 {
		keep := int(r.Entries[0].Index) - int(s.snap.Index) - 1
		if keep < 0 || keep > len(s.log) {
			return fmt.Errorf("storage: gap in log before index %d", r.Entries[0].Index)
		}
		s.log = append(s.log[:keep], r.Entries...)
	}
	return nil
}

func encode(r record) ([]byte, error) {
	payload, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	buf := binary.BigEndian.AppendUint32(nil, uint32(len(payload)))
	buf = binary.BigEndian.AppendUint32(buf, crc32.ChecksumIEEE(payload))
	return append(buf, payload...), nil
}

// replay applies each record and returns the length of the intact prefix.
func replay(data []byte, s *state) (int, error) {
	off := 0
	for off+8 <= len(data) {
		end := off + 8 + int(binary.BigEndian.Uint32(data[off:]))
		if end > len(data) {
			break // incomplete record
		}
		if crc32.ChecksumIEEE(data[off+8:end]) != binary.BigEndian.Uint32(data[off+4:]) {
			if end == len(data) {
				break // damaged last record
			}
			return 0, fmt.Errorf("storage: checksum mismatch at offset %d", off)
		}
		var r record
		if err := json.Unmarshal(data[off+8:end], &r); err != nil {
			return 0, err
		}
		if err := s.apply(r); err != nil {
			return 0, err
		}
		off = end
	}
	return off, nil
}

// Open reads the log in dir, creating it if needed, and returns the saved hard
// state and the entries after the snapshot.
//
// An incomplete or damaged last record is the result of a crash during a save:
// it is cut off. Damage with more data after it is an error.
func Open(dir string) (*Store, raft.HardState, []raft.Entry, error) {
	f, err := os.OpenFile(filepath.Join(dir, "wal"), os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return nil, raft.HardState{}, nil, err
	}
	s := &Store{dir: dir, f: f}
	if err := s.load(); err != nil {
		f.Close()
		return nil, raft.HardState{}, nil, err
	}
	return s, s.state.hard, append([]raft.Entry(nil), s.state.log...), nil
}

func (s *Store) load() error {
	data, err := io.ReadAll(s.f)
	if err != nil {
		return err
	}
	size, err := replay(data, &s.state)
	if err != nil {
		return err
	}
	// Cut off a half-written record, or new records would land after it.
	if size < len(data) {
		if err := s.f.Truncate(int64(size)); err != nil {
			return err
		}
		if err := s.f.Sync(); err != nil {
			return err
		}
	}
	return syncDir(s.dir) // in case the file is new
}

// Snapshot returns the saved snapshot, or a zero one.
func (s *Store) Snapshot() raft.Snapshot { return s.state.snap }

// Save appends one record and returns only once it is on disk. A nil hard state
// means unchanged. Entries replace the saved log from entries[0].Index onward.
func (s *Store) Save(hard *raft.HardState, entries []raft.Entry) error {
	if hard == nil && len(entries) == 0 {
		return nil
	}
	r := record{Hard: hard, Entries: entries}
	data, err := encode(r)
	if err != nil {
		return err
	}
	if _, err := s.f.Write(data); err != nil {
		return err
	}
	if err := s.f.Sync(); err != nil {
		return err
	}
	return s.state.apply(r)
}

// SaveSnapshot saves snap and drops the entries it covers. It writes a new file
// and renames it over the old one, so a crash leaves one or the other.
func (s *Store) SaveSnapshot(snap raft.Snapshot) error {
	next := s.state
	if err := next.apply(record{Snapshot: &snap}); err != nil {
		return err
	}
	data, err := encode(record{Hard: &next.hard, Snapshot: &snap, Entries: next.log})
	if err != nil {
		return err
	}

	tmp := filepath.Join(s.dir, "wal.tmp")
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if err == nil {
		err = os.Rename(tmp, filepath.Join(s.dir, "wal"))
	}
	if err != nil {
		f.Close()
		return err
	}
	s.f.Close()
	s.f, s.state = f, next
	return syncDir(s.dir)
}

func (s *Store) Close() error { return s.f.Close() }

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

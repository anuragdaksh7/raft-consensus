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
// The file is a sequence of records, one per Save:
//
//	length   uint32, big endian: size of the payload
//	checksum uint32, big endian: CRC-32 (IEEE) of the payload
//	payload  JSON
type Store struct {
	f *os.File
}

type Record struct {
	Hard    *raft.HardState
	Entries []raft.Entry
}

func encode(r Record) ([]byte, error) {
	// 	returns:
	// 4 bytes: payload length
	// 4 bytes: CRC-32 of the payload
	// the payload, json.Marshal(r)
	payload, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	length := uint32(len(payload))
	checksum := crc32.ChecksumIEEE(payload)
	buf := make([]byte, 8+len(payload))
	binary.BigEndian.PutUint32(buf[0:4], length)
	binary.BigEndian.PutUint32(buf[4:8], checksum)
	copy(buf[8:], payload)
	return buf, nil
}

// Open reads the log in dir, creating it if needed, and returns what was saved.
//
// An incomplete or damaged LAST record is the result of a crash during Save:
// it is cut off. Damage with more data after it is an error.
func Open(dir string) (*Store, raft.HardState, []raft.Entry, error) {
	var hard raft.HardState
	var log []raft.Entry

	f, err := os.OpenFile(filepath.Join(dir, "wal"), os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return nil, hard, nil, err
	}
	fail := func(err error) (*Store, raft.HardState, []raft.Entry, error) {
		f.Close()
		return nil, raft.HardState{}, nil, err
	}
	data, err := io.ReadAll(f)
	if err != nil {
		return fail(err)
	}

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
			return fail(fmt.Errorf("storage: checksum mismatch at offset %d", off))
		}
		var rec Record
		if err := json.Unmarshal(data[off+8:end], &rec); err != nil {
			return fail(err)
		}
		if rec.Hard != nil {
			hard = *rec.Hard
		}
		if len(rec.Entries) > 0 {
			keep := int(rec.Entries[0].Index) - 1
			if keep < 0 || keep > len(log) {
				return fail(fmt.Errorf("storage: gap in log before index %d", keep+1))
			}
			log = append(log[:keep], rec.Entries...)
		}
		off = end
	}
	// Cut off a half-written record, or new records would land after it.
	if off < len(data) {
		if err := f.Truncate(int64(off)); err != nil {
			return fail(err)
		}
		if err := f.Sync(); err != nil {
			return fail(err)
		}
	}
	// A newly created file also needs its directory entry on disk.
	d, err := os.Open(dir)
	if err != nil {
		return fail(err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fail(err)
	}
	return &Store{f: f}, hard, log, nil
}

// Save appends one record and returns only once it is on disk. A nil hard state
// means unchanged. Entries replace the saved log from entries[0].Index onward.
func (s *Store) Save(hard *raft.HardState, entries []raft.Entry) error {
	if hard == nil && len(entries) == 0 {
		return nil
	}
	encoded, err := encode(Record{Hard: hard, Entries: entries})
	if err != nil {
		return err
	}
	_, err = s.f.Write(encoded)
	if err != nil {
		return err
	}
	return s.f.Sync()
}

// Close releases the file.
func (s *Store) Close() error { return s.f.Close() }

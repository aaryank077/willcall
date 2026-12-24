// Package storage keeps a node's term, vote, log and snapshot on disk.
//
// There are two files. "snapshot" holds the latest snapshot. "wal" holds the
// log after it, as a sequence of frames:
//
//	magic  uint32  marks the start of a frame
//	length uint32  bytes of payload
//	crc    uint32  CRC-32C of length and payload
//	payload
//
// Each Save writes one frame, followed by one fsync, however many entries it
// covers. A crash can therefore damage only the last frame, and nothing had been
// promised on the strength of it, so Open cuts it off. A damaged frame with an
// intact one after it is not a crash but lost data, and Open refuses to go on.
//
// Both files are replaced by writing a temporary file, syncing it, and renaming.
package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"

	"github.com/aaryank077/willcall/internal/wire"
	"github.com/aaryank077/willcall/raft"
)

const (
	walName  = "wal"
	snapName = "snapshot"
	tmp      = ".tmp"

	frameMagic = 0x4C4C4357 // "WCLL"
	headerSize = 12
)

// Payload flags.
const (
	hasBase  = 1 << iota // first frame only: the snapshot the log follows
	hasState             // term and vote
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// ErrCorrupt means that data which had been saved is damaged.
var ErrCorrupt = errors.New("storage: corrupt")

// State is what was on disk.
type State struct {
	HardState raft.HardState
	Snapshot  raft.Snapshot
	Entries   []raft.Entry
}

// Store is an open data directory. After any error it must not be used again: a
// failed fsync leaves no way to know what is on disk.
type Store struct {
	fs  FS
	wal File
}

// Open reads the directory, repairs a torn last write, and gets ready to append.
func Open(fsys FS) (*Store, State, error) {
	s := &Store{fs: fsys}
	var st State

	b, err := fsys.ReadFile(snapName)
	switch {
	case err == nil:
		payload, n, ok := readFrame(b)
		if !ok || n != len(b) {
			return nil, st, fmt.Errorf("%w: snapshot", ErrCorrupt)
		}
		d := wire.NewDecoder(payload)
		st.Snapshot = raft.Snapshot(raft.DecodeEntry(d))
		if err := d.Finish(); err != nil {
			return nil, st, fmt.Errorf("%w: snapshot: %v", ErrCorrupt, err)
		}
	case !errors.Is(err, fs.ErrNotExist):
		return nil, st, err
	}

	b, err = fsys.ReadFile(walName)
	if errors.Is(err, fs.ErrNotExist) {
		if st.Snapshot.Index != 0 {
			return nil, st, fmt.Errorf("%w: there is a snapshot but no log", ErrCorrupt)
		}
		return s, st, s.rewrite(st)
	} else if err != nil {
		return nil, st, err
	}
	size, finished, err := readLog(b, &st)
	if err != nil {
		return nil, st, err
	}
	if !finished {
		return s, st, s.rewrite(st)
	}
	if s.wal, err = fsys.OpenAppend(walName, int64(size)); err != nil {
		return nil, st, err
	}
	// After a killed process, as opposed to a power cut, we may just have read
	// bytes that were written but never synced. The node is about to rely on
	// them, so sync them now, along with any rename that was cut short.
	if err := s.wal.Sync(); err != nil {
		return nil, st, err
	}
	return s, st, fsys.SyncDir()
}

// readLog replays the frames in b into st and returns how many bytes are good.
// It is not finished if a crash came between saving a snapshot and rewriting
// the log: the log on disk then still follows an older snapshot, and appending
// to it would leave a gap.
func readLog(b []byte, st *State) (size int, finished bool, err error) {
	var base raft.Snapshot
	var log []raft.Entry
	at := 0
	for at < len(b) {
		payload, n, ok := readFrame(b[at:])
		if !ok {
			if at == 0 || frameAfter(b[at+1:]) {
				return 0, false, fmt.Errorf("%w: log damaged at byte %d", ErrCorrupt, at)
			}
			break
		}
		d := wire.NewDecoder(payload)
		flags := d.Byte()
		if (flags&hasBase != 0) != (at == 0) {
			return 0, false, fmt.Errorf("%w: log frame at byte %d is out of place", ErrCorrupt, at)
		}
		if flags&hasBase != 0 {
			base.Index, base.Term = d.Uint(), d.Uint()
		}
		if flags&hasState != 0 {
			st.HardState = raft.HardState{Term: d.Uint(), Vote: int(d.Uint())}
		}
		entries := raft.DecodeEntries(d)
		if err := d.Finish(); err != nil {
			return 0, false, fmt.Errorf("%w: log frame at byte %d: %v", ErrCorrupt, at, err)
		}
		if len(entries) > 0 {
			first, next := entries[0].Index, base.Index+uint64(len(log))+1
			if first <= base.Index || first > next {
				return 0, false, fmt.Errorf("%w: log jumps to entry %d, expected at most %d", ErrCorrupt, first, next)
			}
			log = append(log[:first-base.Index-1], entries...)
		}
		at += n
	}
	if at == 0 {
		return 0, false, fmt.Errorf("%w: log is empty", ErrCorrupt)
	}

	// Keep what follows the snapshot only if the two agree.
	snap := st.Snapshot
	if base.Index > snap.Index {
		return 0, false, fmt.Errorf("%w: log starts after entry %d but the snapshot ends at %d", ErrCorrupt, base.Index, snap.Index)
	}
	if skip := snap.Index - base.Index; skip > 0 {
		if skip <= uint64(len(log)) && log[skip-1].Term == snap.Term {
			log = log[skip:]
		} else {
			log = nil
		}
	}
	st.Entries = log
	return at, base.Index == snap.Index, nil
}

func appendFrame(b, payload []byte) []byte {
	b = binary.LittleEndian.AppendUint32(b, frameMagic)
	n := len(b)
	b = binary.LittleEndian.AppendUint32(b, uint32(len(payload)))
	crc := crc32.Update(crc32.Checksum(b[n:n+4], crcTable), crcTable, payload)
	b = binary.LittleEndian.AppendUint32(b, crc)
	return append(b, payload...)
}

// readFrame returns the payload at the start of b and the whole frame's size.
func readFrame(b []byte) (payload []byte, size int, ok bool) {
	if len(b) < headerSize || binary.LittleEndian.Uint32(b) != frameMagic {
		return nil, 0, false
	}
	n := uint64(binary.LittleEndian.Uint32(b[4:]))
	if n > uint64(len(b)-headerSize) {
		return nil, 0, false
	}
	payload = b[headerSize : headerSize+n]
	crc := crc32.Update(crc32.Checksum(b[4:8], crcTable), crcTable, payload)
	if crc != binary.LittleEndian.Uint32(b[8:]) {
		return nil, 0, false
	}
	return payload, headerSize + int(n), true
}

// frameAfter reports whether an intact frame starts anywhere in b.
func frameAfter(b []byte) bool {
	for i := range b {
		if _, _, ok := readFrame(b[i:]); ok {
			return true
		}
	}
	return false
}

func encodeState(b []byte, hs raft.HardState) []byte {
	b = wire.AppendUint(b, hs.Term)
	return wire.AppendUint(b, uint64(hs.Vote))
}

// Save makes a changed term or vote (nil if unchanged) and new entries durable.
// Entries replace anything already at or after the first one's index.
func (s *Store) Save(hs *raft.HardState, entries []raft.Entry) error {
	p := []byte{0}
	if hs != nil {
		p[0] |= hasState
		p = encodeState(p, *hs)
	}
	p = raft.AppendEntries(p, entries)
	if _, err := s.wal.Write(appendFrame(nil, p)); err != nil {
		return err
	}
	return s.wal.Sync()
}

// SaveSnapshot stores a snapshot and shrinks the log to what follows it.
func (s *Store) SaveSnapshot(st State) error {
	b := appendFrame(nil, raft.AppendEntry(nil, raft.Entry(st.Snapshot)))
	f, err := s.replace(snapName, b)
	if err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return s.rewrite(st)
}

// rewrite starts a new log that follows st.Snapshot.
func (s *Store) rewrite(st State) error {
	p := []byte{hasBase | hasState}
	p = wire.AppendUint(p, st.Snapshot.Index)
	p = wire.AppendUint(p, st.Snapshot.Term)
	p = encodeState(p, st.HardState)
	p = raft.AppendEntries(p, st.Entries)
	f, err := s.replace(walName, appendFrame(nil, p))
	if err != nil {
		return err
	}
	if s.wal != nil {
		s.wal.Close() // the old log, already unlinked
	}
	s.wal = f
	return nil
}

// replace swaps in a whole new file and leaves it open at its end.
func (s *Store) replace(name string, b []byte) (File, error) {
	f, err := s.fs.Create(name + tmp)
	if err != nil {
		return nil, err
	}
	if _, err = f.Write(b); err == nil {
		err = f.Sync()
	}
	if err == nil {
		err = s.fs.Rename(name+tmp, name)
	}
	if err == nil {
		err = s.fs.SyncDir()
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func (s *Store) Close() error { return s.wal.Close() }

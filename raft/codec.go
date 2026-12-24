package raft

import (
	"encoding/binary"
	"errors"
)

// The encoding is shared by the network and the write-ahead log: unsigned
// varints for numbers, length-prefixed bytes for data.

var errCodec = errors.New("raft: malformed encoding")

func appendBytes(b, v []byte) []byte {
	return append(binary.AppendUvarint(b, uint64(len(v))), v...)
}

// AppendEntry adds the encoding of e to b.
func AppendEntry(b []byte, e Entry) []byte {
	b = binary.AppendUvarint(b, e.Index)
	b = binary.AppendUvarint(b, e.Term)
	return appendBytes(b, e.Data)
}

// Decoder reads values back. After the first error every read returns zero.
type Decoder struct {
	b   []byte
	err error
}

func NewDecoder(b []byte) *Decoder { return &Decoder{b: b} }

// Finish reports an error if anything was malformed or left over.
func (d *Decoder) Finish() error {
	if d.err == nil && len(d.b) != 0 {
		d.err = errCodec
	}
	return d.err
}

func (d *Decoder) fail() { d.err, d.b = errCodec, nil }

func (d *Decoder) Uint() uint64 {
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.fail()
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *Decoder) Byte() byte {
	if len(d.b) == 0 {
		d.fail()
		return 0
	}
	v := d.b[0]
	d.b = d.b[1:]
	return v
}

// Bytes returns a slice of the input, not a copy; nil if empty.
func (d *Decoder) Bytes() []byte {
	n := d.Uint()
	if n > uint64(len(d.b)) {
		d.fail()
		return nil
	}
	if n == 0 {
		return nil
	}
	v := d.b[:n:n]
	d.b = d.b[n:]
	return v
}

func (d *Decoder) Entry() Entry {
	return Entry{Index: d.Uint(), Term: d.Uint(), Data: d.Bytes()}
}

// Entries reads a count followed by that many entries.
func (d *Decoder) Entries() []Entry {
	n := d.Uint()
	if n > uint64(len(d.b)) { // each entry takes at least three bytes
		d.fail()
		return nil
	}
	var es []Entry
	for ; n > 0 && d.err == nil; n-- {
		es = append(es, d.Entry())
	}
	return es
}

// AppendEntries adds a count followed by the entries.
func AppendEntries(b []byte, es []Entry) []byte {
	b = binary.AppendUvarint(b, uint64(len(es)))
	for _, e := range es {
		b = AppendEntry(b, e)
	}
	return b
}

// EncodeMessage returns the wire form of m.
func EncodeMessage(m Message) []byte {
	var flags byte
	if m.OK {
		flags |= 1
	}
	if m.Snapshot != nil {
		flags |= 2
	}
	b := []byte{byte(m.Type), flags}
	for _, v := range [...]uint64{
		uint64(m.From), uint64(m.To), m.Term, m.LogIndex, m.LogTerm,
		m.Commit, m.Seq, m.Match, m.ConflictTerm, m.ConflictIndex,
	} {
		b = binary.AppendUvarint(b, v)
	}
	b = AppendEntries(b, m.Entries)
	if s := m.Snapshot; s != nil {
		b = AppendEntry(b, Entry(*s))
	}
	return b
}

// DecodeMessage reads what EncodeMessage wrote. The result shares b's memory.
func DecodeMessage(b []byte) (Message, error) {
	d := NewDecoder(b)
	m := Message{Type: MsgType(d.Byte())}
	flags := d.Byte()
	m.OK = flags&1 != 0
	m.From, m.To = int(d.Uint()), int(d.Uint())
	m.Term, m.LogIndex, m.LogTerm = d.Uint(), d.Uint(), d.Uint()
	m.Commit, m.Seq, m.Match = d.Uint(), d.Uint(), d.Uint()
	m.ConflictTerm, m.ConflictIndex = d.Uint(), d.Uint()
	m.Entries = d.Entries()
	if flags&2 != 0 {
		s := Snapshot(d.Entry())
		m.Snapshot = &s
	}
	if err := d.Finish(); err != nil {
		return Message{}, err
	}
	if m.Type < VoteReq || m.Type > SnapResp || (m.Type == SnapReq) != (m.Snapshot != nil) {
		return Message{}, errCodec
	}
	return m, nil
}

package raft

import (
	"github.com/aaryank077/willcall/internal/wire"
)

// AppendEntry adds the encoding of e to b.
func AppendEntry(b []byte, e Entry) []byte {
	b = wire.AppendUint(b, e.Index)
	b = wire.AppendUint(b, e.Term)
	return wire.AppendBytes(b, e.Data)
}

// DecodeEntry reads what AppendEntry wrote.
func DecodeEntry(d *wire.Decoder) Entry {
	return Entry{Index: d.Uint(), Term: d.Uint(), Data: d.Bytes()}
}

// AppendEntries adds a count followed by the entries.
func AppendEntries(b []byte, es []Entry) []byte {
	b = wire.AppendUint(b, uint64(len(es)))
	for _, e := range es {
		b = AppendEntry(b, e)
	}
	return b
}

// DecodeEntries reads what AppendEntries wrote.
func DecodeEntries(d *wire.Decoder) []Entry {
	var es []Entry
	for range d.Count() {
		es = append(es, DecodeEntry(d))
	}
	return es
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
		b = wire.AppendUint(b, v)
	}
	b = AppendEntries(b, m.Entries)
	if s := m.Snapshot; s != nil {
		b = AppendEntry(b, Entry(*s))
	}
	return b
}

// DecodeMessage reads what EncodeMessage wrote. The result shares b's memory.
func DecodeMessage(b []byte) (Message, error) {
	d := wire.NewDecoder(b)
	m := Message{Type: MsgType(d.Byte())}
	flags := d.Byte()
	m.OK = flags&1 != 0
	m.From, m.To = int(d.Uint()), int(d.Uint())
	m.Term, m.LogIndex, m.LogTerm = d.Uint(), d.Uint(), d.Uint()
	m.Commit, m.Seq, m.Match = d.Uint(), d.Uint(), d.Uint()
	m.ConflictTerm, m.ConflictIndex = d.Uint(), d.Uint()
	m.Entries = DecodeEntries(d)
	if flags&2 != 0 {
		s := Snapshot(DecodeEntry(d))
		m.Snapshot = &s
	}
	if err := d.Finish(); err != nil {
		return Message{}, err
	}
	if m.Type < VoteReq || m.Type > PreVoteResp || (m.Type == SnapReq) != (m.Snapshot != nil) {
		return Message{}, wire.ErrMalformed
	}
	return m, nil
}

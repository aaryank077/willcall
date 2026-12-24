package raft

import (
	"fmt"
	"math/rand/v2"
	"slices"
)

// Config describes one node. Times are in ticks; the caller decides how long a
// tick is.
type Config struct {
	ID    int
	Nodes []int // every node, including this one

	ElectionMin int // a timeout is picked from [ElectionMin, ElectionMax]
	ElectionMax int
	Heartbeat   int

	MaxEntries int // most entries in one message

	Rand *rand.Rand // picks election timeouts
	Bugs Bugs
}

// maxMessageBytes stops a message from growing once it holds this much data.
const maxMessageBytes = 1 << 20

// snapshotPatience is how many heartbeats a leader waits before it sends a
// snapshot again.
const snapshotPatience = 20

// peer is what a leader knows about another node.
type peer struct {
	id       int
	next     uint64 // next entry to send
	match    uint64 // highest entry known to be on that node's disk
	ackSeq   uint64 // latest round it has answered
	inflight uint64 // round that carried entries not yet answered, or 0
	snapWait int    // heartbeats left before the snapshot is sent again
	voted    bool   // for the current vote or pre-vote
	heard    bool   // has answered since the last quorum check
}

type read struct {
	id  uint64
	seq uint64 // round that must be confirmed; 0 until the term's blank entry commits
}

// Raft is one node's consensus state. It is not safe for concurrent use.
type Raft struct {
	cfg   Config
	peers []*peer // in Nodes order, without this node

	role   Role
	term   uint64
	vote   int
	leader int

	snap    Snapshot // everything before the log
	log     []Entry  // log[i].Index == snap.Index+1+i
	commit  uint64
	applied uint64 // handed to the caller

	elapsed int
	timeout int
	silence int    // ticks since a leader was heard from
	check   int    // leader: ticks since the last quorum check
	attempt uint64 // numbers this node's pre-votes
	seq     uint64
	round   bool // owe every peer a message
	reads   []read

	// Pending output.
	savedState HardState
	unsaved    uint64 // first entry not yet handed over for saving, or 0
	newSnap    bool
	msgs       []Message
	readyReads []uint64
}

// New builds a node from what was on disk; all three are zero for a new node.
func New(cfg Config, hs HardState, snap Snapshot, log []Entry) *Raft {
	if cfg.MaxEntries <= 0 {
		cfg.MaxEntries = 512
	}
	r := &Raft{
		cfg: cfg, term: hs.Term, vote: hs.Vote, savedState: hs,
		snap: snap, log: slices.Clone(log),
		commit: snap.Index, applied: snap.Index,
	}
	for i, e := range r.log {
		if e.Index != snap.Index+1+uint64(i) {
			panic(fmt.Sprintf("raft: log has entry %d where %d belongs", e.Index, snap.Index+1+uint64(i)))
		}
	}
	for _, id := range cfg.Nodes {
		if id != cfg.ID {
			r.peers = append(r.peers, &peer{id: id})
		}
	}
	r.resetTimer()
	return r
}

func (r *Raft) Role() Role           { return r.role }
func (r *Raft) Term() uint64         { return r.term }
func (r *Raft) Leader() int          { return r.leader }
func (r *Raft) Commit() uint64       { return r.commit }
func (r *Raft) LastIndex() uint64    { return r.snap.Index + uint64(len(r.log)) }
func (r *Raft) Snapshot() Snapshot   { return r.snap }
func (r *Raft) HardState() HardState { return HardState{r.term, r.vote} }

// Log is the entries after the snapshot. The caller must not change it, or keep
// it past the next call.
func (r *Raft) Log() []Entry { return r.log }

// Settled reports whether this node leads and has committed an entry of its own
// term, so that its state includes everything earlier leaders committed.
func (r *Raft) Settled() bool {
	return r.role == Leader && r.termAt(r.commit) == r.term
}

func (r *Raft) termAt(i uint64) uint64 {
	if i == r.snap.Index {
		return r.snap.Term
	}
	return r.log[i-r.snap.Index-1].Term
}

func (r *Raft) majority() int { return len(r.cfg.Nodes)/2 + 1 }

func (r *Raft) resetTimer() {
	r.elapsed = 0
	r.timeout = r.cfg.ElectionMin + r.cfg.Rand.IntN(r.cfg.ElectionMax-r.cfg.ElectionMin+1)
}

func (r *Raft) send(m Message) {
	m.From, m.Term = r.cfg.ID, r.term
	r.msgs = append(r.msgs, m)
}

// Tick advances the node's clock by one tick.
func (r *Raft) Tick() {
	r.elapsed++
	r.silence++
	if r.role == Leader {
		if r.check++; r.check >= r.cfg.ElectionMax {
			r.checkQuorum()
			if r.role != Leader {
				return
			}
		}
		if r.elapsed >= r.cfg.Heartbeat {
			r.elapsed = 0
			r.round = true
			for _, p := range r.peers {
				p.inflight = 0 // unanswered for a whole heartbeat: send again
				if p.snapWait > 0 {
					p.snapWait--
				}
			}
		}
		return
	}
	if r.elapsed >= r.timeout {
		r.preCampaign()
	}
}

// checkQuorum makes a leader step down if it has not heard from a majority for
// a whole election timeout. A leader that can send but not receive would
// otherwise hold on to its followers for good and never commit anything.
func (r *Raft) checkQuorum() {
	r.check = 0
	heard := 1
	for _, p := range r.peers {
		if p.heard {
			heard++
		}
		p.heard = false
	}
	if heard < r.majority() && !r.cfg.Bugs.NoQuorumCheck {
		r.follow(r.term, 0)
	}
}

// preCampaign asks the others whether they would vote for this node. Only if a
// majority would does it start a new term, so a node that has been cut off
// cannot run up its term and unseat the leader when it returns.
func (r *Raft) preCampaign() {
	if r.cfg.Bugs.NoPreVote {
		r.campaign()
		return
	}
	r.role = PreCandidate
	r.leader = 0
	r.attempt++
	r.resetTimer()
	r.requestVotes(PreVoteReq)
	r.countVotes()
}

func (r *Raft) requestVotes(t MsgType) {
	last := r.LastIndex()
	for _, p := range r.peers {
		p.voted = false
		r.send(Message{Type: t, To: p.id, Seq: r.attempt, LogIndex: last, LogTerm: r.termAt(last)})
	}
}

func (r *Raft) campaign() {
	r.role = Candidate
	r.term++
	r.vote = r.cfg.ID
	r.leader = 0
	r.resetTimer()
	r.requestVotes(VoteReq)
	r.countVotes()
}

func (r *Raft) countVotes() {
	votes := 1
	for _, p := range r.peers {
		if p.voted {
			votes++
		}
	}
	if votes < r.majority() {
		return
	}
	if r.role == PreCandidate {
		r.campaign()
		return
	}
	r.role = Leader
	r.check = 0
	r.leader = r.cfg.ID
	r.elapsed = 0
	r.seq = 0
	r.round = true
	for _, p := range r.peers {
		*p = peer{id: p.id, next: r.LastIndex() + 1}
	}
	r.append(nil) // the blank entry: commits everything before it
}

func (r *Raft) follow(term uint64, leader int) {
	if r.role != Follower {
		r.role = Follower
		r.reads = nil
		r.round = false
		r.resetTimer()
	}
	if term > r.term {
		r.term, r.vote = term, 0
	}
	r.leader = leader
}

func (r *Raft) append(data []byte) uint64 {
	i := r.LastIndex() + 1
	r.log = append(r.log, Entry{Index: i, Term: r.term, Data: data})
	r.markUnsaved(i)
	return i
}

func (r *Raft) markUnsaved(i uint64) {
	if r.unsaved == 0 || i < r.unsaved {
		r.unsaved = i
	}
}

// Propose appends a command if this node leads. The command is committed once
// an entry with this index and term comes back in Output.Committed.
func (r *Raft) Propose(data []byte) (index, term uint64, ok bool) {
	if r.role != Leader {
		return 0, 0, false
	}
	return r.append(data), r.term, true
}

// ReadIndex asks to serve a read that sees every write finished before now. The
// id comes back in Output.Reads when that is safe. If this node stops leading
// first, the id never comes back.
func (r *Raft) ReadIndex(id uint64) bool {
	if r.role != Leader {
		return false
	}
	if r.cfg.Bugs.UnconfirmedReads {
		r.readyReads = append(r.readyReads, id)
		return true
	}
	rd := read{id: id}
	if r.Settled() {
		rd.seq = r.seq + 1
		r.round = true
	}
	r.reads = append(r.reads, rd)
	return true
}

// Step handles one message.
func (r *Raft) Step(m Message) {
	if m.Term > r.term {
		r.follow(m.Term, 0)
	}
	if m.Term < r.term {
		// Tell a stale sender about the new term. Stale replies need no answer.
		switch m.Type {
		case VoteReq:
			r.send(Message{Type: VoteResp, To: m.From})
		case PreVoteReq:
			r.send(Message{Type: PreVoteResp, To: m.From, Seq: m.Seq})
		case AppendReq, SnapReq:
			r.send(Message{Type: AppendResp, To: m.From})
		}
		return
	}
	switch m.Type {
	case VoteReq:
		r.onVoteReq(m)
	case VoteResp:
		if p := r.peer(m.From); r.role == Candidate && m.OK && p != nil {
			p.voted = true
			r.countVotes()
		}
	case PreVoteReq:
		r.onPreVoteReq(m)
	case PreVoteResp:
		if p := r.peer(m.From); r.role == PreCandidate && m.OK && m.Seq == r.attempt && p != nil {
			p.voted = true
			r.countVotes()
		}
	case AppendReq:
		r.hearLeader(m)
		r.onAppend(m)
	case SnapReq:
		r.hearLeader(m)
		r.onSnapshot(m)
	case AppendResp, SnapResp:
		if r.role == Leader {
			r.onAppendResp(m)
		}
	}
}

func (r *Raft) peer(id int) *peer {
	for _, p := range r.peers {
		if p.id == id {
			return p
		}
	}
	return nil
}

func (r *Raft) hearLeader(m Message) {
	r.follow(m.Term, m.From)
	r.resetTimer()
	r.silence = 0
}

// upToDate reports whether a candidate's log is at least as good as ours.
func (r *Raft) upToDate(m Message) bool {
	last := r.LastIndex()
	lastTerm := r.termAt(last)
	return m.LogTerm > lastTerm || m.LogTerm == lastTerm && m.LogIndex >= last
}

// onPreVoteReq says whether this node would vote for the sender in the next
// term. It promises nothing, so there is nothing to save. A node that has a
// working leader says no.
func (r *Raft) onPreVoteReq(m Message) {
	leaderless := r.role != Leader && (r.leader == 0 || r.silence >= r.cfg.ElectionMin)
	r.send(Message{Type: PreVoteResp, To: m.From, Seq: m.Seq, OK: leaderless && r.upToDate(m)})
}

func (r *Raft) onVoteReq(m Message) {
	grant := r.upToDate(m) && (r.vote == 0 || r.vote == m.From)
	if grant {
		r.follow(m.Term, 0) // stop asking for ourselves
		r.vote = m.From
		r.resetTimer()
	}
	r.send(Message{Type: VoteResp, To: m.From, OK: grant})
}

func (r *Raft) onAppend(m Message) {
	resp := Message{Type: AppendResp, To: m.From, Seq: m.Seq, LogIndex: m.LogIndex}
	prev, prevTerm, entries := m.LogIndex, m.LogTerm, m.Entries
	end := prev + uint64(len(entries))

	// Whatever the snapshot covers is committed, so it already matches.
	if prev < r.snap.Index {
		skip := min(r.snap.Index-prev, uint64(len(entries)))
		entries = entries[skip:]
		prev, prevTerm = r.snap.Index, r.snap.Term
		if end <= r.snap.Index {
			resp.OK, resp.Match = true, end
			r.send(resp)
			return
		}
	}

	if last := r.LastIndex(); prev > last {
		resp.ConflictIndex = last + 1
		r.send(resp)
		return
	}
	if t := r.termAt(prev); t != prevTerm {
		first := prev
		for first > r.snap.Index+1 && r.termAt(first-1) == t {
			first--
		}
		resp.ConflictTerm, resp.ConflictIndex = t, first
		r.send(resp)
		return
	}

	if r.cfg.Bugs.TruncateOnAppend && len(entries) > 0 {
		r.log = r.log[:prev-r.snap.Index]
	}
	for i, e := range entries {
		if e.Index <= r.LastIndex() {
			if r.termAt(e.Index) == e.Term {
				continue // already have it; keep whatever follows
			}
			if e.Index <= r.commit {
				panic(fmt.Sprintf("raft: node %d told to replace committed entry %d", r.cfg.ID, e.Index))
			}
			r.log = r.log[:e.Index-r.snap.Index-1]
		}
		r.log = append(r.log, entries[i:]...)
		r.markUnsaved(e.Index)
		break
	}
	if c := min(m.Commit, end); c > r.commit {
		r.commit = c
	}
	resp.OK, resp.Match = true, end
	r.send(resp)
}

func (r *Raft) onSnapshot(m Message) {
	s := *m.Snapshot
	resp := Message{Type: SnapResp, To: m.From, Seq: m.Seq, OK: true, Match: s.Index}
	if s.Index > r.commit {
		if s.Index <= r.LastIndex() && r.termAt(s.Index) == s.Term {
			r.log = slices.Clone(r.log[s.Index-r.snap.Index:])
		} else {
			r.log = nil
		}
		r.snap = s
		r.commit = s.Index
		r.applied = s.Index
		r.newSnap = true
	}
	r.send(resp)
}

func (r *Raft) onAppendResp(m Message) {
	p := r.peer(m.From)
	if p == nil {
		return
	}
	p.heard = true
	p.ackSeq = max(p.ackSeq, m.Seq)
	if m.OK {
		if m.Match > p.match {
			p.match = m.Match
			r.advanceCommit()
		}
		p.next = max(p.next, p.match+1)
		if m.Seq >= p.inflight {
			p.inflight = 0
		}
		if p.match >= r.snap.Index {
			p.snapWait = 0
		}
		return
	}
	if p.snapWait > 0 || m.LogIndex != p.next-1 {
		return // about a request we have moved past
	}
	next := m.ConflictIndex
	if m.ConflictTerm != 0 {
		// If we also have that term, skip to the end of our run of it.
		for i := m.LogIndex; i > r.snap.Index; i-- {
			if t := r.termAt(i); t == m.ConflictTerm {
				next = i + 1
				break
			} else if t < m.ConflictTerm {
				break
			}
		}
	}
	p.next = max(min(next, m.LogIndex), p.match+1)
	// Try again at once, unless that would repeat the same request: a follower
	// that rejects what it once accepted can wait for the next heartbeat.
	if p.next <= m.LogIndex {
		r.sendAppend(p, true)
	}
}

// advanceCommit moves the commit index to the highest entry on a majority.
func (r *Raft) advanceCommit() {
	match := []uint64{r.LastIndex()}
	for _, p := range r.peers {
		match = append(match, p.match)
	}
	slices.Sort(match)
	n := match[len(match)-r.majority()]
	if n <= r.commit {
		return
	}
	// Section 5.4.2: only entries of the current term commit by counting.
	if r.termAt(n) != r.term && !r.cfg.Bugs.CommitOldTerm {
		return
	}
	r.commit = n
	if r.Settled() {
		for i := range r.reads {
			if r.reads[i].seq == 0 {
				r.reads[i].seq = r.seq + 1
				r.round = true
			}
		}
	}
}

// sendAppend sends p what it is missing. Without entries it still serves as a
// heartbeat and as a leadership check.
func (r *Raft) sendAppend(p *peer, withEntries bool) {
	m := Message{Type: AppendReq, To: p.id, Seq: r.seq, Commit: r.commit}
	if p.next <= r.snap.Index {
		if p.snapWait == 0 {
			p.snapWait = snapshotPatience
			s := r.snap
			r.send(Message{Type: SnapReq, To: p.id, Seq: r.seq, Snapshot: &s})
			return
		}
		m.LogIndex, m.LogTerm = r.snap.Index, r.snap.Term
		r.send(m)
		return
	}
	m.LogIndex, m.LogTerm = p.next-1, r.termAt(p.next-1)
	if withEntries && p.next <= r.LastIndex() {
		from := p.next - r.snap.Index - 1
		n, size := 0, 0
		for _, e := range r.log[from:] {
			if n == r.cfg.MaxEntries || size > maxMessageBytes {
				break
			}
			n, size = n+1, size+len(e.Data)
		}
		// Copied, because our log may be cut and rewritten before this is sent.
		m.Entries = slices.Clone(r.log[from : from+uint64(n)])
		p.inflight = r.seq
	}
	r.send(m)
}

func (r *Raft) flushAppends() {
	pending := func(p *peer) bool {
		return p.inflight == 0 && p.snapWait == 0 && p.next <= r.LastIndex()
	}
	if !r.round && !slices.ContainsFunc(r.peers, pending) {
		return
	}
	r.seq++
	for _, p := range r.peers {
		if withEntries := pending(p); r.round || withEntries {
			r.sendAppend(p, withEntries)
		}
	}
	r.round = false
}

func (r *Raft) confirmReads() {
	acks := []uint64{r.seq}
	for _, p := range r.peers {
		acks = append(acks, p.ackSeq)
	}
	slices.Sort(acks)
	confirmed := acks[len(acks)-r.majority()]
	n := 0
	for n < len(r.reads) && r.reads[n].seq != 0 && r.reads[n].seq <= confirmed {
		r.readyReads = append(r.readyReads, r.reads[n].id)
		n++
	}
	r.reads = r.reads[n:]
}

// Ready returns the work produced since the last call. Calling it after several
// inputs lets one fsync cover all of them.
func (r *Raft) Ready() Output {
	if r.role == Leader {
		if len(r.peers) == 0 {
			r.advanceCommit()
		}
		r.flushAppends()
		if len(r.reads) > 0 {
			r.confirmReads()
		}
	}
	var out Output
	if hs := r.HardState(); hs != r.savedState {
		out.HardState = &hs
		r.savedState = hs
	}
	if r.newSnap {
		s := r.snap
		out.Snapshot = &s
	} else if r.unsaved != 0 {
		out.Entries = slices.Clone(r.log[r.unsaved-r.snap.Index-1:])
	}
	r.newSnap, r.unsaved = false, 0
	if r.commit > r.applied {
		out.Committed = slices.Clone(r.log[r.applied-r.snap.Index : r.commit-r.snap.Index])
		r.applied = r.commit
	}
	out.Messages, r.msgs = r.msgs, nil
	out.Reads, r.readyReads = r.readyReads, nil
	return out
}

// Compact drops the log up to index, which the caller has applied and captured
// in data. Call it only after the last Ready's entries have been saved.
func (r *Raft) Compact(index uint64, data []byte) {
	if index <= r.snap.Index || index > r.applied {
		panic(fmt.Sprintf("raft: cannot compact to %d (snapshot %d, applied %d)", index, r.snap.Index, r.applied))
	}
	term := r.termAt(index)
	r.log = slices.Clone(r.log[index-r.snap.Index:])
	r.snap = Snapshot{Index: index, Term: term, Data: data}
}

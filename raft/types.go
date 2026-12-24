// Package raft is the Raft consensus algorithm as a plain state machine.
//
// It follows Figure 2 of the extended Raft paper (Ongaro and Ousterhout), with
// pre-vote and check quorum from Ongaro's dissertation. There
// is no clock, network, disk or goroutine in here: the caller feeds in messages
// and clock ticks, then calls Ready to learn what to save, send and apply. The
// same code therefore runs in the simulator and on real machines.
package raft

// Role is what a node currently believes it is.
type Role uint8

const (
	Follower     Role = iota
	PreCandidate      // asking whether it could win, before it disturbs anyone
	Candidate
	Leader
)

func (r Role) String() string {
	return [...]string{"follower", "pre-candidate", "candidate", "leader"}[r]
}

// Entry is one slot of the replicated log. Empty Data marks the blank entry a
// leader commits at the start of its term.
type Entry struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// HardState must be on disk before any message that depends on it is sent.
type HardState struct {
	Term uint64
	Vote int // 0 means no vote yet; node ids start at 1
}

// Snapshot replaces every log entry up to and including Index.
type Snapshot struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// MsgType names the RPCs of Figure 2 and Figure 13, and the pre-vote of section
// 9.6 of Ongaro's dissertation.
type MsgType uint8

const (
	VoteReq MsgType = iota + 1
	VoteResp
	AppendReq
	AppendResp
	SnapReq
	SnapResp
	PreVoteReq
	PreVoteResp
)

func (t MsgType) String() string {
	switch t {
	case VoteReq:
		return "VoteReq"
	case VoteResp:
		return "VoteResp"
	case AppendReq:
		return "AppendReq"
	case AppendResp:
		return "AppendResp"
	case SnapReq:
		return "SnapReq"
	case SnapResp:
		return "SnapResp"
	case PreVoteReq:
		return "PreVoteReq"
	case PreVoteResp:
		return "PreVoteResp"
	}
	return "Unknown"
}

// Message is every RPC in one struct; unused fields stay zero.
type Message struct {
	Type MsgType
	From int
	To   int
	Term uint64

	// VoteReq and PreVoteReq: the candidate's last entry. AppendReq: the entry just before
	// Entries. AppendResp: echoes the request's LogIndex, so the leader can
	// ignore rejections of requests it has since moved past.
	LogIndex uint64
	LogTerm  uint64

	Entries []Entry
	Commit  uint64

	// Seq numbers a leader's rounds of messages, and replies echo it. A read is
	// safe once a majority has echoed a round that began after the read did.
	// Pre-votes number their attempts with it in the same way.
	Seq uint64

	OK    bool   // vote granted, or entries accepted
	Match uint64 // highest entry known to match the leader

	// Fast catch-up: the term of the conflicting entry and its first index.
	// ConflictTerm is 0 when the follower's log is simply too short.
	ConflictTerm  uint64
	ConflictIndex uint64

	Snapshot *Snapshot
}

// Output is the work produced since the last call to Ready. The caller must do
// it in this order: save Snapshot, HardState and Entries; then send Messages;
// then apply Snapshot and Committed; then answer Reads.
type Output struct {
	// Snapshot arrived from the leader. Save it with the whole remaining log
	// (Raft.Log), which it may have cut; Entries is nil in that case.
	Snapshot *Snapshot
	// HardState is non-nil when it changed.
	HardState *HardState
	// Entries go at Entries[0].Index, replacing anything there or after it.
	Entries   []Entry
	Messages  []Message
	Committed []Entry
	// Reads lists the ids passed to ReadIndex that may be answered once
	// Committed has been applied.
	Reads []uint64
}

// Bugs switches on deliberate mistakes so that tests can prove they would be
// noticed. No command sets these.
type Bugs struct {
	CommitOldTerm    bool // count copies of entries from older terms
	TruncateOnAppend bool // a late duplicate erases newer entries
	UnconfirmedReads bool // answer reads without asking a majority
	NoQuorumCheck    bool // keep leading while hearing from nobody
	NoPreVote        bool // start elections without asking first
}

package raft

import (
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"
)

func newNode(id int, hs HardState, log []Entry, bugs Bugs) *Raft {
	return New(Config{
		ID: id, Nodes: []int{1, 2, 3, 4, 5}, ElectionMin: 10, ElectionMax: 20, Heartbeat: 3,
		Rand: rand.New(rand.NewPCG(1, uint64(id))), Bugs: bugs,
	}, hs, Snapshot{}, log)
}

func entries(terms ...uint64) (es []Entry) {
	for i, t := range terms {
		es = append(es, Entry{Index: uint64(i + 1), Term: t, Data: []byte{byte(t)}})
	}
	return es
}

func terms(r *Raft) (ts []uint64) {
	for _, e := range r.Log() {
		ts = append(ts, e.Term)
	}
	return ts
}

// elect makes r a candidate and hands it the pre-votes and votes it needs.
func elect(t *testing.T, r *Raft, voters ...int) {
	t.Helper()
	for r.Role() == Follower {
		r.Tick()
	}
	for _, m := range r.Ready().Messages {
		if m.Type == PreVoteReq && slices.Contains(voters, m.To) {
			r.Step(Message{Type: PreVoteResp, From: m.To, Term: m.Term, Seq: m.Seq, OK: true})
		}
	}
	for _, v := range voters {
		r.Step(Message{Type: VoteResp, From: v, Term: r.Term(), OK: true})
	}
	if r.Role() != Leader {
		t.Fatalf("node is %v after %d votes", r.Role(), len(voters))
	}
	r.Ready()
}

// Section 5.4.2 and Figure 8: an old entry on a majority is not yet committed.
func TestOldTermCommitsOnlyWithNewEntry(t *testing.T) {
	for _, buggy := range []bool{false, true} {
		r := newNode(1, HardState{Term: 3}, entries(1, 2), Bugs{CommitOldTerm: buggy})
		elect(t, r, 2, 3)
		ack := func(from int, match uint64) {
			r.Step(Message{Type: AppendResp, From: from, Term: r.Term(), OK: true, Match: match, Seq: 1})
		}
		ack(2, 2)
		ack(3, 2)
		if committed := r.Commit() == 2; committed != buggy {
			t.Fatalf("buggy %v: commit is %d after copying only old entries", buggy, r.Commit())
		}
		ack(2, 3)
		ack(3, 3)
		if r.Commit() != 3 {
			t.Fatalf("commit is %d with this term's entry on a majority", r.Commit())
		}
	}
}

func TestLateDuplicateKeepsNewerEntries(t *testing.T) {
	r := newNode(2, HardState{Term: 1}, nil, Bugs{})
	all := entries(1, 1, 1)
	r.Step(Message{Type: AppendReq, From: 1, Term: 1, Entries: all})
	r.Step(Message{Type: AppendReq, From: 1, Term: 1, Entries: all[:1]})
	if r.LastIndex() != 3 {
		t.Fatalf("log ends at %d, want 3", r.LastIndex())
	}
}

// The six followers of Figure 7 must all end up with the leader's log, skipping
// back a term at a time.
func TestCatchUp(t *testing.T) {
	leaderLog := []uint64{1, 1, 1, 4, 4, 5, 5, 6, 6, 6}
	followers := [][]uint64{
		{1, 1, 1, 4, 4, 5, 5, 6, 6},
		{1, 1, 1, 4},
		{1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 6},
		{1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 7, 7},
		{1, 1, 1, 4, 4, 4, 4},
		{1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 3},
	}
	for i, log := range followers {
		l := newNode(1, HardState{Term: 7}, entries(leaderLog...), Bugs{})
		f := newNode(2, HardState{Term: 7}, entries(log...), Bugs{})
		elect(t, l, 3, 4)
		for range 3 { // its first messages were lost; the heartbeat repeats them
			l.Tick()
		}
		rejected := 0
		for range 20 {
			for _, m := range l.Ready().Messages {
				if m.To == 2 && m.Type == AppendReq {
					f.Step(m)
				}
			}
			for _, m := range f.Ready().Messages {
				if m.Type == AppendResp && !m.OK {
					rejected++
				}
				l.Step(m)
			}
		}
		if want := append(leaderLog[:10:10], 8); !reflect.DeepEqual(terms(f), want) {
			t.Errorf("follower %d has terms %v, want %v", i, terms(f), want)
		}
		if rejected > 3 {
			t.Errorf("follower %d took %d rejections", i, rejected)
		}
	}
}

func TestReadNeedsMajority(t *testing.T) {
	r := newNode(1, HardState{}, nil, Bugs{})
	elect(t, r, 2, 3)
	r.ReadIndex(7)
	resp := Message{Type: AppendResp, Term: r.Term(), OK: true, Match: 1, Seq: 1}
	for _, from := range []int{2, 3} { // commits the blank entry
		resp.From = from
		r.Step(resp)
	}
	if out := r.Ready(); len(out.Reads) != 0 {
		t.Fatal("read answered by replies sent before it could be checked")
	}
	resp.Seq = 2
	resp.From = 2
	r.Step(resp)
	r.Step(resp) // a duplicate is not a second node
	if out := r.Ready(); len(out.Reads) != 0 {
		t.Fatal("read answered with two nodes of five")
	}
	resp.From = 3
	r.Step(resp)
	if out := r.Ready(); !reflect.DeepEqual(out.Reads, []uint64{7}) {
		t.Fatalf("reads %v, want [7]", out.Reads)
	}
}

// A leader that can send but not receive has to let go of its followers.
func TestLeaderStepsDownWithoutMajority(t *testing.T) {
	for _, answering := range [][]int{nil, {2}, {2, 3}} {
		r := newNode(1, HardState{}, nil, Bugs{})
		elect(t, r, 2, 3)
		for range 100 {
			r.Tick()
			for _, m := range r.Ready().Messages {
				if m.Type == AppendReq && slices.Contains(answering, m.To) {
					r.Step(Message{Type: AppendResp, From: m.To, Term: m.Term, Seq: m.Seq, OK: true})
				}
			}
		}
		if leads := r.Role() == Leader; leads != (len(answering) == 2) {
			t.Errorf("node is %v while %d of the 4 others answer", r.Role(), len(answering))
		}
	}
}

func TestPreVote(t *testing.T) {
	// Asking changes nothing, however long nobody answers.
	r := newNode(1, HardState{Term: 5, Vote: 2}, entries(1, 5), Bugs{})
	for range 1000 {
		r.Tick()
		if out := r.Ready(); out.HardState != nil {
			t.Fatalf("a node cut off from the rest saved %+v", *out.HardState)
		}
	}

	ask := func(voter *Raft, last, lastTerm uint64) bool {
		voter.Ready()
		voter.Step(Message{Type: PreVoteReq, From: 3, Term: 5, Seq: 9, LogIndex: last, LogTerm: lastTerm})
		out := voter.Ready()
		if out.HardState != nil || len(out.Messages) != 1 || out.Messages[0].Seq != 9 {
			t.Fatalf("a pre-vote gave %+v", out)
		}
		return out.Messages[0].OK
	}
	voter := newNode(2, HardState{Term: 5}, entries(1, 5), Bugs{})
	if !ask(voter, 2, 5) {
		t.Error("refused a good candidate while there is no leader")
	}
	if ask(voter, 9, 4) {
		t.Error("accepted a candidate with an older log")
	}
	voter.Step(Message{Type: AppendReq, From: 1, Term: 5, LogIndex: 2, LogTerm: 5})
	if ask(voter, 2, 5) {
		t.Error("accepted a candidate while the leader is alive")
	}
}

func FuzzDecodeMessage(f *testing.F) {
	f.Add(EncodeMessage(Message{Type: AppendReq, From: 1, To: 2, Term: 3, LogIndex: 4, LogTerm: 2, Entries: entries(1, 2), Commit: 1, Seq: 9}))
	f.Add(EncodeMessage(Message{Type: SnapReq, From: 1, To: 2, Term: 3, Snapshot: &Snapshot{Index: 5, Term: 2, Data: []byte("x")}}))
	f.Add(EncodeMessage(Message{Type: AppendResp, OK: true, Match: 300, ConflictTerm: 1, ConflictIndex: 2}))
	f.Fuzz(func(t *testing.T, b []byte) {
		m, err := DecodeMessage(b)
		if err != nil {
			return
		}
		again, err := DecodeMessage(EncodeMessage(m))
		if err != nil || !reflect.DeepEqual(m, again) {
			t.Fatalf("%+v became %+v (%v)", m, again, err)
		}
	})
}

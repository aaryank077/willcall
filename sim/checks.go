package sim

import (
	"bytes"
	"maps"
	"slices"

	"github.com/aaryank077/willcall/raft"
	"github.com/aaryank077/willcall/ticket"
)

// checker watches every node after every step, comparing each with what all of
// them have done so far.
type checker struct {
	w *world

	leaders map[uint64]int       // term -> who led it
	entries map[position]content // every entry any log ever held
	log     []applied            // log[i] is entry i+1 as first applied anywhere

	requests map[request]*ticket.Reply // first effect of each buyer request
	eventOf  map[uint64]string         // order -> event
	places   map[uint64]ticket.Command // order -> the hold that made it
	owner    map[[2]string]uint64      // event, seat -> order it was sold to
	sold     map[string]int            // event -> general admission places sold
	promised map[uint64]string         // order a buyer has seen as sold -> buyer
}

type position struct{ index, term uint64 }

type content struct {
	prevTerm uint64
	data     []byte
}

type applied struct {
	raft.Entry
	leaderTerm uint64 // the applying node's term: committed by then
	reply      ticket.Reply
}

type request struct {
	buyer string
	num   uint64
}

// seenState is a node as of its last check.
type seenState struct {
	role raft.Role
	term uint64
	base uint64
	log  []raft.Entry
}

func (c *checker) init(w *world) {
	*c = checker{
		w: w, leaders: map[uint64]int{}, entries: map[position]content{},
		requests: map[request]*ticket.Reply{}, eventOf: map[uint64]string{},
		places: map[uint64]ticket.Command{}, owner: map[[2]string]uint64{},
		sold: map[string]int{}, promised: map[uint64]string{},
	}
}

func (c *checker) started(h *host) {
	h.seen = seenState{}
	c.step(h)
}

// step checks Raft's safety properties (Figure 3 of the paper) for the node
// that just ran.
func (c *checker) step(h *host) {
	w, r := c.w, h.node.Raft()
	role, term, snap, log := r.Role(), r.Term(), r.Snapshot(), r.Log()
	seen := &h.seen
	w.note(uint64(w.now), uint64(h.id), uint64(role), term, r.LastIndex(), r.Commit())

	if term < seen.term {
		w.fail("node %d went from term %d back to %d", h.id, seen.term, term)
	}
	stillLeads := role == raft.Leader && seen.role == raft.Leader && term == seen.term
	if snap.Index != seen.base {
		w.res.Stats.Snapshots++
		if want := c.log[snap.Index-1].Term; want != snap.Term {
			w.fail("node %d has a snapshot to %d/%d, but entry %d was committed in term %d", h.id, snap.Index, snap.Term, snap.Index, want)
		}
	}

	// Log Matching: an index and term always mean the same entry with the same
	// predecessor. By induction, everything before it is the same too.
	prev := snap.Term
	for _, e := range log {
		if i := e.Index - seen.base - 1; e.Index <= seen.base || i >= uint64(len(seen.log)) || seen.log[i].Term != e.Term {
			at, now := position{e.Index, e.Term}, content{prev, e.Data}
			if old, ok := c.entries[at]; !ok {
				c.entries[at] = now
				w.res.Stats.Entries++
			} else if old.prevTerm != now.prevTerm || !bytes.Equal(old.data, now.data) {
				w.fail("log matching: node %d has a different entry %d of term %d", h.id, e.Index, e.Term)
			}
			if stillLeads && e.Index <= seen.base+uint64(len(seen.log)) {
				w.fail("leader append-only: node %d replaced entry %d while leading term %d", h.id, e.Index, term)
			}
		}
		prev = e.Term
	}
	if stillLeads && r.LastIndex() < seen.base+uint64(len(seen.log)) {
		w.fail("leader append-only: node %d dropped entries while leading term %d", h.id, term)
	}

	if role == raft.Leader && !stillLeads {
		// Election Safety: one leader per term.
		if other, ok := c.leaders[term]; ok && other != h.id {
			w.fail("election safety: nodes %d and %d both lead term %d", other, h.id, term)
		}
		c.leaders[term] = h.id
		w.res.Stats.Elections++
		w.trace("node %d leads term %d", h.id, term)
		w.hunt(h)
		// Leader Completeness: it has everything committed in earlier terms.
		for _, a := range c.log[min(snap.Index, uint64(len(c.log))):] {
			if a.leaderTerm >= term {
				break
			}
			if a.Index > r.LastIndex() || log[a.Index-snap.Index-1].Term != a.Term {
				w.fail("leader completeness: node %d leads term %d without committed entry %d/%d", h.id, term, a.Index, a.Term)
				break
			}
		}
	}

	seen.role, seen.term, seen.base = role, term, snap.Index
	seen.log = append(seen.log[:0], log...)
}

// applied runs as a node applies an entry.
func (c *checker) applied(h *host, e raft.Entry, cmd *ticket.Command, r ticket.Reply) {
	w := c.w
	if e.Index <= uint64(len(c.log)) {
		// State Machine Safety: every node applies the same entry here, and
		// the office answers the same.
		first := c.log[e.Index-1]
		if first.Term != e.Term || !bytes.Equal(first.Data, e.Data) {
			w.fail("state machine safety: node %d applied %d/%d %s, another applied %d/%d %s",
				h.id, e.Index, e.Term, e.Data, first.Index, first.Term, first.Data)
		} else if !sameReply(first.reply, r) {
			w.fail("nodes disagree on entry %d %s: node %d says %+v, another said %+v", e.Index, e.Data, h.id, r, first.reply)
		}
		return
	}
	if e.Index != uint64(len(c.log))+1 {
		w.fail("node %d applied entry %d, but nobody applied %d", h.id, e.Index, len(c.log)+1)
		return
	}
	c.log = append(c.log, applied{e, h.node.Raft().Term(), r})
	if cmd == nil {
		return
	}
	w.trace("entry %d applied: %s -> %+v", e.Index, e.Data, r)
	if err := h.node.Office().Check(); err != nil {
		w.fail("after entry %d: %v", e.Index, err)
	}

	if cmd.Buyer != "" && r.Code != ticket.Stale {
		id := request{cmd.Buyer, cmd.Num}
		if first := c.requests[id]; first == nil {
			c.requests[id] = &r
		} else if !sameReply(*first, r) {
			w.fail("%s's request %d ran twice: first %+v, then %+v", cmd.Buyer, cmd.Num, *first, r)
		}
	}
	switch cmd.Op {
	case ticket.OpHold:
		if r.Code == ticket.OK {
			c.eventOf[r.Order] = cmd.Event
			c.places[r.Order] = *cmd
		}
	case ticket.OpExpire:
		for _, id := range r.Ended {
			w.res.Stats.Expired++
			c.internal(Expired, id)
		}
	case ticket.OpDecline:
		if r.Code == ticket.OK {
			w.res.Stats.Declined++
			c.internal(Rejected, cmd.Order)
		}
	case ticket.OpConfirm:
		if r.Code == ticket.OK {
			w.res.Stats.Sold++
			c.internal(Confirmed, cmd.Order)
			c.sell(cmd.Order)
		}
	}
}

func sameReply(a, b ticket.Reply) bool {
	return a.Code == b.Code && a.Order == b.Order && a.Until == b.Until && slices.Equal(a.Ended, b.Ended)
}

func (c *checker) internal(k Kind, order uint64) {
	c.w.res.History = append(c.w.res.History, Op{
		Kind: k, Event: c.eventOf[order], Order: order,
		Call: c.w.now, Return: c.w.now, Answered: true,
	})
}

// sell keeps its own record of who bought what, apart from the office's.
func (c *checker) sell(order uint64) {
	hold := c.places[order]
	for _, s := range hold.Seats {
		k := [2]string{hold.Event, s}
		if first, ok := c.owner[k]; ok {
			c.w.fail("seat %s of %s sold twice, to orders %d and %d", s, hold.Event, first, order)
		}
		c.owner[k] = order
	}
	if c.sold[hold.Event] += hold.Qty; c.sold[hold.Event] > c.w.res.Capacity {
		c.w.fail("%s sold %d places of %d", hold.Event, c.sold[hold.Event], c.w.res.Capacity)
	}
}

// confirmed notes that a buyer has been told they own their seats.
func (c *checker) confirmed(b *buyer, order uint64) { c.promised[order] = b.name }

// watchSettle ends the run once the cluster is quiet after the last fault.
func (w *world) watchSettle() {
	if w.settled() {
		w.done = true
		return
	}
	w.after(50*ms, w.watchSettle)
}

func (w *world) settled() bool {
	l := w.leader()
	if l == nil || len(w.buyers) == 0 || slices.ContainsFunc(w.buyers, func(b *buyer) bool { return b.busy || b.left > 0 }) {
		return false
	}
	last := l.node.Raft().LastIndex()
	for _, h := range w.hosts {
		if h.node == nil || h.node.Applied() != last || h.node.Raft().LastIndex() != last || h.node.Raft().Term() != l.node.Raft().Term() {
			return false
		}
	}
	_, held := l.node.Office().NextDeadline()
	return !held && len(l.node.Office().Paying()) == 0
}

// finish runs the end-of-run checks and completes the history.
func (w *world) finish() {
	st := &w.res.Stats
	st.SimulatedMicros = w.now
	for _, h := range w.hosts {
		st.CrashesInDisk += h.disk.crashedIn
		st.TornWrites += h.disk.diskTorn
	}
	c := &w.check
	for i := range w.res.History {
		op := &w.res.History[i]
		if !op.Answered && op.Buyer > 0 {
			if r := c.requests[request{w.buyers[op.Buyer-1].name, op.Num}]; r != nil {
				op.Reply = *r
			}
		}
	}
	if w.res.Violation != nil {
		return
	}

	want := w.hosts[0].node.Office().Snapshot()
	for _, h := range w.hosts {
		if got := h.node.Office().Snapshot(); !bytes.Equal(got, want) {
			w.fail("nodes 1 and %d ended in different states:\n%s\n%s", h.id, want, got)
		}
		if err := h.node.Office().Check(); err != nil {
			w.fail("node %d ended with a broken office: %v", h.id, err)
		}
	}
	office := w.hosts[0].node.Office()
	for _, id := range slices.Sorted(maps.Keys(c.promised)) {
		if o, _ := office.Order(id); o == nil || o.Status != ticket.Sold || o.Buyer != c.promised[id] {
			w.fail("%s was told order %d is theirs, but it ended as %+v", c.promised[id], id, o)
		}
	}
	for _, o := range office.Orders() {
		n, want := w.pay.charged[o.ID], 0
		if o.Status == ticket.Sold {
			want = 1
		}
		if n != want {
			w.fail("order %d ended %s but was charged %d times", o.ID, o.Status, n)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(w.pay.charged)) {
		if o, _ := office.Order(id); o == nil {
			w.fail("order %d was charged but does not exist", id)
		}
	}
}

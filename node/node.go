// Package node joins the Raft core, the ticket office and storage into one
// replica.
//
// Like the parts it joins, it has no clock, network or goroutine: the caller
// passes in ticks, messages and requests, then calls Flush. The real server and
// the simulator both drive this same code.
package node

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strconv"

	"github.com/aaryank077/willcall/raft"
	"github.com/aaryank077/willcall/storage"
	"github.com/aaryank077/willcall/ticket"
)

// TickMillis is how much clock time one tick stands for.
const TickMillis = 5

// Raft timing, from section 9.3 of the paper: 150-300 ms election timeouts.
const (
	electionMin = 150 / TickMillis
	electionMax = 300 / TickMillis
	heartbeat   = 50 / TickMillis
)

// Env is how a node reaches the outside. Flush calls it; it must not call back
// into the node.
type Env interface {
	Send(raft.Message)
	// Reply answers the request with this id. Each request gets one reply,
	// unless the node stops first.
	Reply(id uint64, r Result)
	// Charge asks the payment service for money. The answer comes back through
	// PaymentResult; if it does not, the node asks again.
	Charge(Charge)
}

// Charge is one call to the payment service. Calls with the same Key are the
// same charge.
type Charge struct {
	Key    string `json:"key"`
	Order  uint64 `json:"order"`
	Amount int64  `json:"amount"`
}

// Failure says why a request got no answer from the ticket office.
type Failure string

const (
	// NotLeader: the request had no effect. Ask Result.Leader, if known.
	NotLeader Failure = "not_leader"
	// Unknown: this node stopped leading, so a write may or may not take
	// effect. Send it again with the same request number to find out.
	Unknown Failure = "unknown"
)

// Result answers one request.
type Result struct {
	Failure Failure // empty if the ticket office answered
	Leader  int     // with a Failure: who leads, or 0

	Reply   ticket.Reply    // writes, and the code of an Order read
	SeatMap *ticket.SeatMap // SeatMap reads; nil if there is no such event
	Order   *ticket.Order   // Order reads
}

// Query is a read: an event's seat map if Event is set, otherwise an order.
type Query struct {
	Event string
	Order uint64
}

// Config describes one node.
type Config struct {
	ID    int
	Nodes []int
	Rand  *rand.Rand

	HoldMillis    int64 // how long a hold lasts
	SnapshotEvery int   // entries between snapshots; 0 means never
	MaxEntries    int   // most entries in one message; 0 means the default
	PaymentRetry  int64 // ms before asking again about an unanswered charge

	// OnApply, if set, sees every entry as it is applied. For checks.
	OnApply func(raft.Entry, *ticket.Command, ticket.Reply)
	Bugs    Bugs
}

// Bugs switches on deliberate mistakes for tests. No command sets these.
type Bugs struct {
	Raft            raft.Bugs
	Ticket          ticket.Bugs
	VoteBeforeSave  bool // answer a vote request, then save the vote
	NewKeyOnFailure bool // each leader makes up its own payment key
}

type pendingWrite struct {
	id          uint64
	index, term uint64
}

type pendingRead struct {
	id    uint64
	term  uint64
	query Query
}

// Node is one replica. It is not safe for concurrent use.
type Node struct {
	cfg    Config
	env    Env
	raft   *raft.Raft
	office *ticket.Office
	store  *storage.Store

	now     int64  // this machine's clock, in ms
	applied uint64 // last entry applied to office

	writes []pendingWrite // by index
	reads  []pendingRead  // by id

	charges map[uint64]int64 // order -> when to ask again; only for lookups
	expire  uint64           // index of an Expire not yet applied, or 0
}

// Open starts a node from its data directory.
func Open(cfg Config, fsys storage.FS, env Env) (*Node, error) {
	store, st, err := storage.Open(fsys)
	if err != nil {
		return nil, err
	}
	n := &Node{
		cfg: cfg, env: env, store: store,
		office:  ticket.New(),
		applied: st.Snapshot.Index,
		charges: map[uint64]int64{},
	}
	n.office.Bugs = cfg.Bugs.Ticket
	if st.Snapshot.Index > 0 {
		if err := n.office.Restore(st.Snapshot.Data); err != nil {
			return nil, err
		}
	}
	n.raft = raft.New(raft.Config{
		ID: cfg.ID, Nodes: cfg.Nodes, Rand: cfg.Rand,
		ElectionMin: electionMin, ElectionMax: electionMax, Heartbeat: heartbeat,
		MaxEntries: cfg.MaxEntries, Bugs: cfg.Bugs.Raft,
	}, st.HardState, st.Snapshot, st.Entries)
	return n, nil
}

// Raft and Office expose the node's state for status pages and checks. The
// caller must not change either.
func (n *Node) Raft() *raft.Raft       { return n.raft }
func (n *Node) Office() *ticket.Office { return n.office }

// Applied is the last log entry the ticket office has seen.
func (n *Node) Applied() uint64 { return n.applied }

// Close closes the data directory.
func (n *Node) Close() error { return n.store.Close() }

// Tick tells the node that TickMillis have passed and what its clock now says.
func (n *Node) Tick(now int64) {
	n.now = now
	n.raft.Tick()
	if n.raft.Settled() {
		n.proposeExpire()
	}
}

// proposeExpire is the only place a clock ends a hold, and only by proposing:
// every node acts on the stamp once it is in the log.
func (n *Node) proposeExpire() {
	if n.expire > n.applied {
		return
	}
	deadline, ok := n.office.NextDeadline()
	if ok && deadline <= max(n.now, n.office.Now()) {
		n.expire, _, _ = n.propose(ticket.Command{Op: ticket.OpExpire})
	}
}

func (n *Node) propose(c ticket.Command) (index, term uint64, ok bool) {
	c.Stamp = n.now
	b, err := json.Marshal(c)
	if err != nil {
		panic(err) // only plain data in there
	}
	return n.raft.Propose(b)
}

// Receive handles a message from another node.
func (n *Node) Receive(m raft.Message) { n.raft.Step(m) }

// Write submits a buyer's command. The id is the caller's, for Env.Reply.
func (n *Node) Write(id uint64, c ticket.Command) {
	switch c.Op {
	case ticket.OpHold:
		c.TTL = n.cfg.HoldMillis
	case ticket.OpCreateEvent, ticket.OpRelease, ticket.OpCheckout:
	default: // buyers may not send the leader's own commands
		n.env.Reply(id, Result{Reply: ticket.Reply{Code: ticket.Invalid}})
		return
	}
	index, term, ok := n.propose(c)
	if !ok {
		n.env.Reply(id, Result{Failure: NotLeader, Leader: n.raft.Leader()})
		return
	}
	n.writes = append(n.writes, pendingWrite{id, index, term})
}

// Read submits a read. Ids must increase from one call to the next.
func (n *Node) Read(id uint64, q Query) {
	n.reads = append(n.reads, pendingRead{id, n.raft.Term(), q})
	if !n.raft.ReadIndex(id) {
		n.reads = n.reads[:len(n.reads)-1]
		n.env.Reply(id, Result{Failure: NotLeader, Leader: n.raft.Leader()})
	}
}

// PaymentResult reports the payment service's answer for an order.
func (n *Node) PaymentResult(order uint64, approved bool) {
	op := ticket.OpDecline
	if approved {
		op = ticket.OpConfirm
	}
	// If this node no longer leads, nothing happens here: the new leader asks
	// again with the same key and gets the same answer.
	n.propose(ticket.Command{Op: op, Order: order})
}

// Flush does the work that the calls since the last Flush gave rise to: it
// saves, then sends, then applies, then answers. After an error the node must
// not be used again.
func (n *Node) Flush() error {
	out := n.raft.Ready()

	if n.cfg.Bugs.VoteBeforeSave {
		for _, m := range out.Messages {
			if m.Type == raft.VoteResp {
				n.env.Send(m)
			}
		}
	}
	if out.Snapshot != nil {
		if err := n.saveSnapshot(); err != nil {
			return err
		}
	} else if out.HardState != nil || len(out.Entries) > 0 {
		if err := n.store.Save(out.HardState, out.Entries); err != nil {
			return err
		}
	}
	for _, m := range out.Messages {
		if n.cfg.Bugs.VoteBeforeSave && m.Type == raft.VoteResp {
			continue
		}
		n.env.Send(m)
	}

	if s := out.Snapshot; s != nil {
		if err := n.office.Restore(s.Data); err != nil {
			return err
		}
		n.applied = s.Index
	}
	for _, e := range out.Committed {
		if err := n.apply(e); err != nil {
			return err
		}
	}
	for _, id := range out.Reads {
		n.answerRead(id)
	}
	n.dropStale()
	if n.raft.Settled() {
		n.chargeOrders()
	} else {
		clear(n.charges)
		n.expire = 0
	}

	if n.cfg.SnapshotEvery > 0 && n.applied-n.raft.Snapshot().Index >= uint64(n.cfg.SnapshotEvery) {
		n.raft.Compact(n.applied, n.office.Snapshot())
		return n.saveSnapshot()
	}
	return nil
}

func (n *Node) saveSnapshot() error {
	return n.store.SaveSnapshot(storage.State{
		HardState: n.raft.HardState(), Snapshot: n.raft.Snapshot(), Entries: n.raft.Log(),
	})
}

func (n *Node) apply(e raft.Entry) error {
	if e.Index != n.applied+1 {
		return fmt.Errorf("node %d: applying entry %d after %d", n.cfg.ID, e.Index, n.applied)
	}
	n.applied = e.Index
	var cmd *ticket.Command
	var reply ticket.Reply
	if len(e.Data) > 0 {
		cmd = new(ticket.Command)
		if err := json.Unmarshal(e.Data, cmd); err != nil {
			return fmt.Errorf("node %d: entry %d: %w", n.cfg.ID, e.Index, err)
		}
		reply = n.office.Apply(*cmd)
		if cmd.Op == ticket.OpConfirm || cmd.Op == ticket.OpDecline {
			delete(n.charges, cmd.Order)
		}
	}
	if n.cfg.OnApply != nil {
		n.cfg.OnApply(e, cmd, reply)
	}
	for len(n.writes) > 0 && n.writes[0].index <= e.Index {
		w := n.writes[0]
		n.writes = n.writes[1:]
		if w.index == e.Index && w.term == e.Term {
			n.env.Reply(w.id, Result{Reply: reply})
		} else { // another leader's entry took its place
			n.env.Reply(w.id, Result{Failure: Unknown, Leader: n.raft.Leader()})
		}
	}
	return nil
}

func (n *Node) answerRead(id uint64) {
	for i, r := range n.reads {
		if r.id != id {
			continue
		}
		n.reads = append(n.reads[:i], n.reads[i+1:]...)
		var res Result
		if r.query.Event != "" {
			res.Reply.Code = ticket.OK
			if res.SeatMap = n.office.SeatMap(r.query.Event); res.SeatMap == nil {
				res.Reply.Code = ticket.NotFound
			}
		} else {
			res.Order, res.Reply.Code = n.office.Order(r.query.Order)
		}
		n.env.Reply(id, res)
		return
	}
}

// dropStale gives up on requests accepted in a term this node no longer leads.
func (n *Node) dropStale() {
	leads := func(term uint64) bool { return n.raft.Role() == raft.Leader && n.raft.Term() == term }
	res := Result{Failure: Unknown, Leader: n.raft.Leader()}
	for len(n.writes) > 0 && !leads(n.writes[0].term) {
		n.env.Reply(n.writes[0].id, res)
		n.writes = n.writes[1:]
	}
	for len(n.reads) > 0 && !leads(n.reads[0].term) {
		n.env.Reply(n.reads[0].id, res)
		n.reads = n.reads[1:]
	}
}

// chargeOrders asks for payment of every order still marked paying. A new
// leader finds its predecessor's unfinished orders here, and the order id as
// the key keeps a repeated question from charging twice.
func (n *Node) chargeOrders() {
	for _, o := range n.office.Paying() {
		if n.now < n.charges[o.ID] {
			continue
		}
		n.charges[o.ID] = n.now + n.cfg.PaymentRetry
		key := strconv.FormatUint(o.ID, 10)
		if n.cfg.Bugs.NewKeyOnFailure {
			key = fmt.Sprintf("%d-%d", o.ID, n.raft.Term())
		}
		n.env.Charge(Charge{Key: key, Order: o.ID, Amount: o.Amount})
	}
}

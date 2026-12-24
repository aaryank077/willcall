// Package sim runs a whole cluster, its buyers and its payment service in one
// goroutine, with a fake network, disk and clock.
//
// One seed decides every delay, crash and purchase, so a failing run can be
// replayed exactly. The nodes run the same code as the real server: only the
// outermost layer (TCP, HTTP, files and timers) is replaced.
package sim

import (
	"container/heap"
	"fmt"
	"io"
	"math/rand/v2"
	"runtime/debug"
	"slices"

	"github.com/aaryank077/willcall/node"
	"github.com/aaryank077/willcall/raft"
	"github.com/aaryank077/willcall/ticket"
)

// Simulated time is in microseconds.
const (
	ms     = int64(1000)
	second = 1000 * ms
)

// Config chooses a run. Everything not set here follows from the seed.
type Config struct {
	Seed  uint64
	Bug   Bug
	Trace io.Writer // if set, receives a line per event
}

// Bug is one deliberate mistake, numbered as in the README.
type Bug int

const (
	NoBug Bug = iota
	VoteBeforeSave
	CommitOldTerm
	TruncateOnAppend
	UnconfirmedReads
	ForgetRequests
	LocalClock
	PartialHold
	NewPaymentKey
	NoQuorumCheck
	NoPreVote
	NumBugs = iota - 1
)

func (b Bug) String() string {
	return [...]string{
		"none",
		"reply to a vote before saving it",
		"commit an older term's entry by counting copies",
		"delete log entries on a late, duplicated message",
		"serve reads without confirming leadership",
		"forget the request numbers when taking a snapshot",
		"expire holds from each node's own clock",
		"take some of the seats when a multi-seat hold fails",
		"use a new payment key after failover",
		"keep leading while hearing from nobody",
		"start elections without asking first",
	}[b]
}

// Result is what a run produced.
type Result struct {
	Seed uint64
	// Violation is the first broken rule, or nil. Linearizability is not judged
	// here: check History for that.
	Violation error
	History   []Op
	Seats     []string // seats in every event
	Capacity  int      // general admission places in every event
	Hash      uint64   // of everything that happened, to compare replays
	Stats     Stats
}

// Stats counts what a run went through, to show that the faults are real.
type Stats struct {
	Nodes, Elections, Crashes, CrashesInDisk, TornWrites int
	Partitions, Dropped, Duplicated, Delivered           int
	Snapshots, SnapshotsSent, Entries, Expired           int
	Sold, Declined, Retries, GaveUp, ChargesRepeated     int
	SimulatedMicros                                      int64
}

// profile is how rough a run is.
type profile struct {
	drop, dup, slow float64 // chance per message
	crashEvery      int64   // mean time between crashes
	cutEvery        int64   // mean time between partitions
	maxDown         int64
	hunt            float64 // chance that a new leader is attacked at once
	fsync           int64   // longest usual fsync
	maxEntries      int
	snapshotEvery   int
	faultsUntil     int64
}

type event struct {
	at  int64
	seq int
	fn  func()
}

type queue []event

func (q queue) Len() int { return len(q) }
func (q queue) Less(i, j int) bool {
	return q[i].at < q[j].at || q[i].at == q[j].at && q[i].seq < q[j].seq
}
func (q queue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *queue) Push(x any)   { *q = append(*q, x.(event)) }
func (q *queue) Pop() any {
	old := *q
	e := old[len(old)-1]
	old[len(old)-1] = event{}
	*q = old[:len(old)-1]
	return e
}

// host is one machine: its disk outlives the node running on it.
type host struct {
	w    *world
	id   int
	disk *disk
	node *node.Node // nil while down
	life int        // counts restarts, so that old timers can tell

	clockOffset int64   // ms
	clockRate   float64 // its clock's speed relative to real time

	inbox     []func(*node.Node)
	busyUntil int64 // waiting for its disk
	waking    bool
	flushCost int64 // how long the current flush's fsyncs take
	syncsSeen int

	seen seenState
}

type world struct {
	cfg  Config
	rng  *rand.Rand
	prof profile

	now   int64
	seq   int
	queue queue
	hosts []*host
	cut   [6][6]bool // cut[from][to]
	calm  bool       // no more faults

	buyers   []*buyer
	requests map[uint64]func(node.Result) // awaiting a node's reply
	nextReq  uint64
	pay      payments
	check    checker
	res      Result
	done     bool
}

// Run plays out one seed.
func Run(cfg Config) Result {
	w := &world{
		cfg:      cfg,
		rng:      rand.New(rand.NewPCG(cfg.Seed, 0x77696c6c63616c6c)),
		requests: map[uint64]func(node.Result){},
	}
	w.res.Seed = cfg.Seed
	w.res.Hash = 14695981039346656037
	w.pay.init(w)
	w.check.init(w)
	w.setup()
	limit := w.prof.faultsUntil + 60*second
	for !w.done && len(w.queue) > 0 {
		e := heap.Pop(&w.queue).(event)
		w.now = e.at
		if w.now > limit {
			w.fail("the cluster did not settle within a minute of the last fault: %s", w.describe())
			break
		}
		e.fn()
	}
	w.finish()
	return w.res
}

func (w *world) pick(options ...int) int { return options[w.rng.IntN(len(options))] }

func (w *world) between(lo, hi int64) int64 { return lo + w.rng.Int64N(hi-lo+1) }

func (w *world) chance(p float64) bool { return w.rng.Float64() < p }

func (w *world) setup() {
	n := w.pick(3, 5)
	w.res.Stats.Nodes = n
	p := &w.prof
	*p = profile{
		drop: w.rng.Float64() * 0.15, dup: w.rng.Float64() * 0.15, slow: w.rng.Float64() * 0.1,
		crashEvery: w.between(300, 3000) * ms, cutEvery: w.between(300, 3000) * ms,
		maxDown: w.between(50, 1500) * ms, fsync: w.between(100, 8000),
		maxEntries: w.pick(1, 2, 64), snapshotEvery: w.pick(0, 5, 15, 40),
		faultsUntil: w.between(4, 8) * second,
	}
	if w.chance(0.3) {
		p.hunt = 0.3 + 0.6*w.rng.Float64()
		p.maxDown = w.between(5, 200) * ms
	}
	w.trace("setup: %d nodes, %+v", n, *p)
	ids := make([]int, n)
	for i := range ids {
		ids[i] = i + 1
	}
	for _, id := range ids {
		h := &host{
			w: w, id: id, disk: newDisk(w.rng),
			clockOffset: 1_000_000 + w.between(-1000, 1000),
			clockRate:   0.9 + 0.2*w.rng.Float64(),
		}
		w.hosts = append(w.hosts, h)
	}
	for _, h := range w.hosts {
		h.start()
	}
	w.setupBuyers()
	w.after(w.exp(p.crashEvery), w.crashLoop)
	w.after(w.exp(p.cutEvery), w.cutLoop)
	w.at(p.faultsUntil, w.calmDown)
}

func (w *world) at(t int64, fn func()) {
	w.seq++
	heap.Push(&w.queue, event{t, w.seq, fn})
}

func (w *world) after(d int64, fn func()) { w.at(w.now+d, fn) }

func (w *world) exp(mean int64) int64 { return int64(w.rng.ExpFloat64()*float64(mean)) + 1 }

// note folds a fact into the run's hash.
func (w *world) note(vs ...uint64) {
	for _, v := range vs {
		w.res.Hash = (w.res.Hash ^ v) * 1099511628211
	}
}

func (w *world) trace(format string, args ...any) {
	if w.cfg.Trace != nil {
		fmt.Fprintf(w.cfg.Trace, "%9.3fms  %s\n", float64(w.now)/1000, fmt.Sprintf(format, args...))
	}
}

func (w *world) fail(format string, args ...any) {
	if w.res.Violation == nil {
		w.res.Violation = fmt.Errorf(format, args...)
		w.trace("VIOLATION: %v", w.res.Violation)
	}
	w.done = true
}

func (w *world) describe() string {
	s := ""
	for _, h := range w.hosts {
		if h.node == nil {
			s += fmt.Sprintf("[%d down] ", h.id)
			continue
		}
		r := h.node.Raft()
		s += fmt.Sprintf("[%d %s term %d last %d applied %d] ", h.id, r.Role(), r.Term(), r.LastIndex(), h.node.Applied())
	}
	return s
}

// The network.

func (w *world) delay() int64 {
	if !w.calm && w.chance(w.prof.slow) {
		return w.between(5*ms, 600*ms) // overtaken by everything sent after it
	}
	return w.between(200, 3*ms)
}

// transmit runs deliver after a network delay, or never, or twice.
func (w *world) transmit(extra int64, deliver func()) {
	if !w.calm && w.chance(w.prof.drop) {
		w.res.Stats.Dropped++
		return
	}
	w.after(extra+w.delay(), deliver)
	if !w.calm && w.chance(w.prof.dup) {
		w.res.Stats.Duplicated++
		w.after(extra+w.delay(), deliver)
	}
}

// Faults.

func (w *world) leader() *host {
	var best *host
	for _, h := range w.hosts {
		if h.node != nil && h.node.Raft().Role() == raft.Leader &&
			(best == nil || h.node.Raft().Term() > best.node.Raft().Term()) {
			best = h
		}
	}
	return best
}

func (w *world) victim() *host {
	if h := w.leader(); h != nil && w.chance(0.6) {
		return h
	}
	return w.hosts[w.rng.IntN(len(w.hosts))]
}

func (w *world) crashLoop() {
	if w.calm {
		return
	}
	victims := []*host{w.victim()}
	if w.chance(0.05) {
		victims = w.hosts
	}
	for _, h := range victims {
		if h.node == nil {
			continue
		}
		if w.chance(0.5) {
			h.disk.crashIn = 1 + w.rng.IntN(8) // in the middle of a write
		} else {
			h.crash()
		}
	}
	w.after(w.exp(w.prof.crashEvery), w.crashLoop)
}

func (w *world) cutLoop() {
	if w.calm {
		return
	}
	w.res.Stats.Partitions++
	w.cut = [6][6]bool{}
	inside := [6]bool{}
	out, in := true, true
	if w.chance(0.6) {
		inside[w.victim().id] = true
	} else {
		for _, h := range w.hosts {
			inside[h.id] = w.chance(0.5)
		}
	}
	switch w.rng.IntN(4) {
	case 0:
		out = false
	case 1:
		in = false
	}
	for a := range w.cut {
		for b := range w.cut {
			w.cut[a][b] = inside[a] && !inside[b] && out || !inside[a] && inside[b] && in
		}
	}
	w.trace("partition: %v cut off, outgoing %v, incoming %v", inside[1:len(w.hosts)+1], out, in)
	epoch := w.res.Stats.Partitions
	w.after(w.between(50*ms, 1500*ms), func() {
		if w.res.Stats.Partitions == epoch {
			w.cut = [6][6]bool{}
			w.trace("partition heals")
		}
	})
	w.after(w.exp(w.prof.cutEvery), w.cutLoop)
}

// hunt attacks a leader as it is elected: some of the others stop hearing from
// it, and it soon crashes. A few of these in a row leave logs that disagree in
// the way Figure 8 of the paper describes, which random crashes rarely do.
func (w *world) hunt(h *host) {
	if w.calm || !w.chance(w.prof.hunt) {
		return
	}
	w.res.Stats.Partitions++
	epoch := w.res.Stats.Partitions
	w.cut = [6][6]bool{}
	for _, o := range w.hosts {
		w.cut[h.id][o.id] = w.chance(0.6)
	}
	w.trace("hunting node %d: cut off from %v", h.id, w.cut[h.id][1:len(w.hosts)+1])
	life := h.life
	w.after(w.between(0, 30*ms), func() {
		if h.life == life && h.node != nil && !w.calm {
			h.crash()
		}
		if w.res.Stats.Partitions == epoch {
			w.cut = [6][6]bool{}
		}
	})
}

func (w *world) calmDown() {
	w.trace("faults stop")
	w.calm = true
	w.cut = [6][6]bool{}
	for _, h := range w.hosts {
		h.disk.crashIn = 0
	}
	w.awaitLeader()
}

// The last fault is a lasting one. Every node is up and no message is lost, but
// one node cannot hear, or cannot be heard, or both. The others are a majority
// that can talk freely, so the office has to stay open. Checking for progress
// only once everything has healed would miss a leader that keeps its followers
// loyal while it hears none of their replies.

const (
	lastCut      = 4 * second // within this a write must finish
	afterHealing = 1 * second // for this long the leader must keep its place
)

func (w *world) awaitLeader() {
	l := w.leader()
	if l == nil || !l.node.Raft().Settled() || slices.ContainsFunc(w.hosts, func(h *host) bool { return h.node == nil }) {
		w.after(20*ms, w.awaitLeader)
		return
	}
	w.res.Stats.Partitions++ // so that an earlier cut's timer leaves this one alone
	victim := l
	if w.chance(0.3) {
		victim = w.hosts[w.rng.IntN(len(w.hosts))]
	}
	deaf, mute := true, true
	switch w.rng.IntN(3) {
	case 0:
		mute = false
	case 1:
		deaf = false
	}
	for _, h := range w.hosts {
		if h != victim {
			w.cut[h.id][victim.id] = deaf
			w.cut[victim.id][h.id] = mute
		}
	}
	w.trace("last cut: node %d (leader: %v), deaf %v, mute %v", victim.id, victim == l, deaf, mute)

	// Anything it had already received is dealt with by then.
	var before uint64
	w.after(second, func() { before = victim.node.Raft().Term() })

	// A hold for an event that does not exist goes through the log like any
	// other, and changes nothing.
	probe := &buyer{w: w, name: "probe", num: 1}
	finished := false
	probe.write(ticket.Command{Op: ticket.OpHold, Event: "nowhere", Seats: []string{"A1"}},
		func(node.Result) { finished = true }, nil)

	w.after(lastCut, func() {
		if !finished {
			w.fail("no write finished in %d s while node %d was cut off (deaf %v, mute %v): %s",
				lastCut/second, victim.id, deaf, mute, w.describe())
			return
		}
		w.heal(victim, before)
	})
}

// heal ends the last cut. The node that was cut off has to fall in behind the
// leader, not unseat it.
//
// One case is allowed: it won its pre-votes just before the cut, so it already
// had a newer term that the others never heard of. Terms cannot go backwards,
// so they need one election to catch up with it.
func (w *world) heal(victim *host, before uint64) {
	l := w.leader()
	if l == nil {
		w.after(20*ms, func() { w.heal(victim, before) })
		return
	}
	w.cut = [6][6]bool{}
	term, own := l.node.Raft().Term(), victim.node.Raft().Term()
	if own > max(term, before) {
		w.fail("node %d was cut off, but went from term %d to %d by itself", victim.id, before, own)
		return
	}
	w.trace("last cut heals; node %d leads term %d", l.id, term)
	w.after(afterHealing, func() {
		if r := l.node.Raft(); own <= term && (r.Role() != raft.Leader || r.Term() != term) {
			w.fail("node %d lost the lead of term %d when node %d came back: %s", l.id, term, victim.id, w.describe())
			return
		}
		w.watchSettle()
	})
}

// Hosts.

func (h *host) clock() int64 {
	return h.clockOffset + int64(float64(h.w.now)/1000*h.clockRate)
}

func (h *host) config() node.Config {
	w := h.w
	ids := make([]int, len(w.hosts))
	for i, o := range w.hosts {
		ids[i] = o.id
	}
	cfg := node.Config{
		ID: h.id, Nodes: ids,
		Rand:       rand.New(rand.NewPCG(w.rng.Uint64(), uint64(h.id))),
		HoldMillis: 1500, PaymentRetry: 400,
		SnapshotEvery: w.prof.snapshotEvery, MaxEntries: w.prof.maxEntries,
		OnApply: func(e raft.Entry, c *ticket.Command, r ticket.Reply) { w.check.applied(h, e, c, r) },
	}
	switch b := &cfg.Bugs; w.cfg.Bug {
	case VoteBeforeSave:
		b.VoteBeforeSave = true
	case CommitOldTerm:
		b.Raft.CommitOldTerm = true
	case TruncateOnAppend:
		b.Raft.TruncateOnAppend = true
	case UnconfirmedReads:
		b.Raft.UnconfirmedReads = true
	case ForgetRequests:
		b.Ticket.ForgetRequests = true
	case LocalClock:
		b.Ticket.LocalClock = h.clock
	case PartialHold:
		b.Ticket.PartialHold = true
	case NewPaymentKey:
		b.NewKeyOnFailure = true
	case NoQuorumCheck:
		b.Raft.NoQuorumCheck = true
	case NoPreVote:
		b.Raft.NoPreVote = true
	}
	return cfg
}

func (h *host) start() {
	h.life++
	h.inbox, h.waking, h.busyUntil = nil, false, 0
	h.guard(func() error {
		n, err := node.Open(h.config(), h.disk, h)
		if err != nil {
			return err
		}
		h.node = n
		return nil
	})
	if h.node == nil {
		return // crashed again while starting, and already due to restart
	}
	h.w.trace("node %d starts: term %d, log to %d, snapshot at %d", h.id,
		h.node.Raft().Term(), h.node.Raft().LastIndex(), h.node.Raft().Snapshot().Index)
	h.w.check.started(h)
	h.tick(h.life)
}

func (h *host) tick(life int) {
	if h.life != life || h.node == nil {
		return
	}
	h.do(func(n *node.Node) { n.Tick(h.clock()) })
	period := float64(node.TickMillis*ms) / h.clockRate
	h.w.after(int64(period), func() { h.tick(life) })
}

func (h *host) crash() {
	w := h.w
	power := w.chance(0.7)
	if power {
		h.disk.powerCut()
	} // otherwise only the process died, and the system still has its writes
	h.disk.crashIn = 0
	h.node = nil
	h.life++
	w.res.Stats.Crashes++
	w.trace("node %d crashes (power cut: %v)", h.id, power)
	down := w.between(5*ms, w.prof.maxDown)
	life := h.life
	w.after(down, func() {
		if h.life == life {
			h.start()
		}
	})
}

// guard runs fn, turning a crash inside the disk into a crashed host and any
// other panic into a violation.
func (h *host) guard(fn func() error) {
	defer func() {
		switch p := recover(); p.(type) {
		case nil:
		case diskCrash:
			h.crash()
		default:
			h.w.fail("node %d panicked: %v\n%s", h.id, p, debug.Stack())
		}
	}()
	if err := fn(); err != nil {
		h.w.fail("node %d stopped: %v", h.id, err)
	}
}

// do gives the node some input. While its disk is busy inputs pile up, and are
// then handled together, as on the real server.
func (h *host) do(fn func(*node.Node)) {
	if h.node == nil {
		return
	}
	h.inbox = append(h.inbox, fn)
	if h.w.now >= h.busyUntil {
		h.process()
	} else if !h.waking {
		h.waking = true
		life := h.life
		h.w.at(h.busyUntil, func() {
			if h.life == life {
				h.waking = false
				h.process()
			}
		})
	}
}

func (h *host) process() {
	w := h.w
	h.flushCost = w.between(50, w.prof.fsync)
	if !w.calm && w.chance(0.01) {
		h.flushCost += w.between(0, 200*ms) // a disk stall
	}
	h.syncsSeen = h.disk.syncs
	inbox := h.inbox
	h.inbox = nil
	h.guard(func() error {
		for _, fn := range inbox {
			fn(h.node)
		}
		return h.node.Flush()
	})
	if h.node == nil || w.done {
		return
	}
	h.busyUntil = w.now + h.wait()
	w.check.step(h)
}

// wait is how long this flush has spent on the disk so far.
func (h *host) wait() int64 {
	if h.disk.syncs == h.syncsSeen {
		return 0
	}
	return h.flushCost
}

// Send, Reply and Charge make host the node's Env.

func (h *host) Send(m raft.Message) {
	w := h.w
	b := raft.EncodeMessage(m)
	if m.Type == raft.SnapReq {
		w.res.Stats.SnapshotsSent++
	}
	w.transmit(h.wait(), func() {
		if w.cut[m.From][m.To] {
			w.res.Stats.Dropped++
			return
		}
		to := w.hosts[m.To-1]
		if to.node == nil {
			return
		}
		got, err := raft.DecodeMessage(b)
		if err != nil {
			w.fail("message did not survive encoding: %v", err)
			return
		}
		w.res.Stats.Delivered++
		if w.cfg.Trace != nil {
			w.trace("%d -> %d  %s", m.From, m.To, describeMessage(got))
		}
		to.do(func(n *node.Node) { n.Receive(got) })
	})
}

func describeMessage(m raft.Message) string {
	s := fmt.Sprintf("%s term %d", m.Type, m.Term)
	switch m.Type {
	case raft.VoteReq, raft.PreVoteReq:
		return fmt.Sprintf("%s, last %d/%d", s, m.LogIndex, m.LogTerm)
	case raft.VoteResp, raft.PreVoteResp:
		return fmt.Sprintf("%s, granted %v", s, m.OK)
	case raft.AppendReq:
		return fmt.Sprintf("%s, %d entries after %d/%d, commit %d, round %d", s, len(m.Entries), m.LogIndex, m.LogTerm, m.Commit, m.Seq)
	case raft.SnapReq:
		return fmt.Sprintf("%s, snapshot to %d/%d", s, m.Snapshot.Index, m.Snapshot.Term)
	}
	return fmt.Sprintf("%s, ok %v, match %d, conflict %d/%d, round %d", s, m.OK, m.Match, m.ConflictIndex, m.ConflictTerm, m.Seq)
}

func (h *host) Reply(id uint64, r node.Result) {
	w := h.w
	answer := w.requests[id]
	delete(w.requests, id)
	w.transmit(h.wait(), func() { answer(r) })
}

func (h *host) Charge(c node.Charge) {
	w := h.w
	life := h.life
	w.pay.charge(h.wait(), c, func(approved bool) {
		if h.life == life { // the connection died with the node
			h.do(func(n *node.Node) { n.PaymentResult(c.Order, approved) })
		}
	})
}

package sim

import (
	"fmt"
	"slices"

	"github.com/aaryank077/willcall/node"
	"github.com/aaryank077/willcall/ticket"
)

// Kind is what a history entry did.
type Kind string

const (
	Hold      Kind = "hold"
	Release   Kind = "release"
	Checkout  Kind = "checkout"
	ReadMap   Kind = "read map"
	ReadOrder Kind = "read order"
	// The office's own steps. They are instantaneous in the history: they
	// happened when the first node applied them.
	Expired   Kind = "expired"
	Confirmed Kind = "confirmed"
	Rejected  Kind = "declined"
)

// Op is one entry of the history: a buyer's request with its answer, or one of
// the office's own steps.
type Op struct {
	Buyer int
	Num   uint64
	Kind  Kind
	Event string
	Seats []string
	Qty   int
	Order uint64

	Call   int64 // simulated time, in microseconds
	Return int64
	// Answered is false if the buyer gave up. Then Reply is what the request
	// did if it took effect, and empty if it never did; either way the buyer
	// cannot say when, so the history lets it happen at any time after Call.
	Answered bool
	Reply    ticket.Reply
	Map      *ticket.SeatMap
	Status   ticket.Status // ReadOrder; empty if the hold has ended
}

func (o Op) String() string {
	return fmt.Sprintf("buyer %d #%d %s %s seats %v +%d order %d -> %v %+v %s",
		o.Buyer, o.Num, o.Kind, o.Event, o.Seats, o.Qty, o.Order, o.Answered, o.Reply, o.Status)
}

const areaName = "floor"

// buyer makes one request at a time and retries it until answered, or until it
// loses patience.
type buyer struct {
	w      *world
	id     int
	name   string
	num    uint64
	leader int // where the last answer came from
	left   int // requests still to make
	busy   bool

	op      *Op
	attempt int

	event string
	order uint64 // current order, or 0
	stage ticket.Status
}

func (w *world) setupBuyers() {
	w.res.Seats = []string{"A1", "A2", "A3", "A4", "A5"}[:w.between(2, 5)]
	w.res.Capacity = int(w.between(1, 4))
	admin := &buyer{w: w, name: "admin"}
	events := []string{"opera", "derby"}
	created := 0
	var next func()
	next = func() {
		if created == len(events) {
			for i := range int(w.between(3, 6)) {
				b := &buyer{w: w, id: i + 1, name: fmt.Sprintf("b%d", i+1), left: int(w.between(5, 14))}
				w.buyers = append(w.buyers, b)
				w.after(w.between(0, 200*ms), b.next)
			}
			return
		}
		cmd := ticket.Command{Op: ticket.OpCreateEvent, New: &ticket.EventSpec{
			Name: events[created], Price: 100, Seats: w.res.Seats,
			Areas: []ticket.AreaSpec{{Name: areaName, Capacity: w.res.Capacity}},
		}}
		admin.num++
		admin.write(cmd, func(r node.Result) {
			if r.Reply.Code != ticket.OK {
				w.fail("creating an event answered %q", r.Reply.Code)
			}
			created++
			next()
		}, nil)
	}
	next()
}

// next picks the buyer's next move.
func (b *buyer) next() {
	w := b.w
	b.busy = false
	if b.left == 0 {
		return
	}
	b.left--
	b.busy = true
	b.num++
	op := &Op{Buyer: b.id, Num: b.num, Call: w.now, Event: b.event, Order: b.order}
	b.op = op
	roll := w.rng.Float64()
	switch {
	case b.stage == ticket.Held && roll < 0.65:
		op.Kind = Checkout
	case b.stage == ticket.Held && roll < 0.8:
		op.Kind = Release
	case b.stage == ticket.Held && roll < 0.9:
		op.Kind = ReadOrder
	case b.stage == ticket.Paying && roll < 0.8:
		op.Kind = ReadOrder
	case roll < 0.6 && b.stage == "":
		b.newHold(op)
	default:
		op.Kind = ReadMap
		if b.stage == "" {
			op.Event = b.pickEvent()
		}
	}

	switch op.Kind {
	case ReadMap:
		b.read(node.Query{Event: op.Event})
	case ReadOrder:
		b.read(node.Query{Order: op.Order})
	case Hold:
		c := ticket.Command{Op: ticket.OpHold, Event: op.Event, Seats: op.Seats, Qty: op.Qty}
		if op.Qty > 0 {
			c.Area = areaName
		}
		b.write(c, b.finish, b.giveUp)
	case Release:
		b.write(ticket.Command{Op: ticket.OpRelease, Order: op.Order}, b.finish, b.giveUp)
	case Checkout:
		b.write(ticket.Command{Op: ticket.OpCheckout, Order: op.Order}, b.finish, b.giveUp)
	}
}

func (b *buyer) pickEvent() string {
	if b.w.chance(0.7) {
		return "opera"
	}
	return "derby"
}

func (b *buyer) newHold(op *Op) {
	w := b.w
	op.Kind, op.Event, op.Order = Hold, b.pickEvent(), 0
	seats := slices.Clone(w.res.Seats)
	w.rng.Shuffle(len(seats), func(i, j int) { seats[i], seats[j] = seats[j], seats[i] })
	op.Seats = seats[:w.rng.IntN(min(len(seats), 3)+1)]
	if len(op.Seats) == 0 || w.chance(0.3) {
		op.Qty = int(w.between(1, 2))
	}
}

func (b *buyer) write(c ticket.Command, done func(node.Result), giveUp func()) {
	c.Buyer, c.Num = b.name, b.num
	b.request(func(n *node.Node, id uint64) { n.Write(id, c) }, done, giveUp)
}

func (b *buyer) read(q node.Query) {
	b.request(func(n *node.Node, id uint64) { n.Read(id, q) }, b.finish, b.giveUp)
}

// request sends to one node after another until one gives a real answer. A nil
// giveUp means never lose patience.
func (b *buyer) request(submit func(*node.Node, uint64), done func(node.Result), giveUp func()) {
	w := b.w
	open := true
	tries := 0
	patience := int(w.between(3, 12))
	var send func()
	send = func() {
		if !open {
			return
		}
		if tries == patience && giveUp != nil {
			open = false
			w.res.Stats.GaveUp++
			giveUp()
			return
		}
		if tries++; tries > 1 {
			w.res.Stats.Retries++
		}
		try := tries
		if b.leader == 0 {
			b.leader = w.hosts[w.rng.IntN(len(w.hosts))].id
		}
		to := w.hosts[b.leader-1]
		w.transmit(0, func() {
			if to.node == nil {
				return
			}
			w.nextReq++
			id := w.nextReq
			w.requests[id] = func(r node.Result) {
				if !open {
					return
				}
				if r.Failure != "" {
					if try != tries {
						return
					}
					b.leader = r.Leader
					tries++ // so that this try's timeout does nothing
					w.after(w.between(5*ms, 50*ms), send)
					return
				}
				open = false
				done(r)
			}
			to.do(func(n *node.Node) { submit(n, id) })
		})
		w.after(w.between(150*ms, 500*ms), func() {
			if open && try == tries {
				b.leader = 0
				send()
			}
		})
	}
	send()
}

func (b *buyer) finish(r node.Result) {
	w, op := b.w, b.op
	op.Return, op.Answered = w.now, true
	op.Reply, op.Map = r.Reply, r.SeatMap
	if r.Order != nil {
		op.Status = r.Order.Status
	}
	w.trace("%v", op)
	w.res.History = append(w.res.History, *op)

	switch op.Kind {
	case Hold:
		if r.Reply.Code == ticket.OK {
			b.event, b.order, b.stage = op.Event, r.Reply.Order, ticket.Held
			if w.chance(0.15) {
				b.order, b.stage = 0, "" // walks away, leaving the hold to run out
			}
		}
	case Release:
		b.order, b.stage = 0, ""
	case Checkout:
		if r.Reply.Code == ticket.Ended {
			b.order, b.stage = 0, ""
		} else {
			b.stage = ticket.Paying
		}
	case ReadOrder:
		switch op.Status {
		case ticket.Sold:
			w.check.confirmed(b, op.Order)
			b.order, b.stage = 0, ""
		case ticket.Declined, "":
			b.order, b.stage = 0, ""
		case ticket.Paying:
			b.stage = ticket.Paying
		}
	}
	w.after(w.between(1*ms, 400*ms), b.next)
}

func (b *buyer) giveUp() {
	b.w.trace("%v", b.op)
	b.w.res.History = append(b.w.res.History, *b.op)
	if b.op.Kind == Release {
		b.order, b.stage = 0, ""
	}
	b.w.after(b.w.between(1*ms, 400*ms), b.next)
}

// payments is the payment service. It remembers its answer to each key.
type payments struct {
	w       *world
	answers map[string]bool
	charged map[uint64]int // order -> times money was taken
}

func (p *payments) init(w *world) {
	*p = payments{w: w, answers: map[string]bool{}, charged: map[uint64]int{}}
}

func (p *payments) charge(extra int64, c node.Charge, done func(approved bool)) {
	w := p.w
	w.transmit(extra, func() {
		approved, repeat := p.answers[c.Key]
		if repeat {
			w.res.Stats.ChargesRepeated++
		} else {
			approved = w.chance(0.75)
			p.answers[c.Key] = approved
			if approved {
				p.charged[c.Order]++
			}
			w.trace("payment %s for order %d: approved %v", c.Key, c.Order, approved)
		}
		think := w.between(1*ms, 100*ms)
		if !w.calm && w.chance(0.1) {
			think = w.between(100*ms, 2000*ms)
		}
		w.transmit(think, func() { done(approved) })
	})
}

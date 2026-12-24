package ticket

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
)

type seat struct {
	Name   string `json:"n"`
	Status Status `json:"s,omitempty"` // empty means available
	Order  uint64 `json:"o,omitempty"`
}

type area struct {
	Name     string `json:"n"`
	Capacity int    `json:"c"`
	Held     int    `json:"h,omitempty"`
	Paying   int    `json:"p,omitempty"`
	Sold     int    `json:"s,omitempty"`
}

func (a *area) free() int { return a.Capacity - a.Held - a.Paying - a.Sold }

// count returns the counter for places in the given state.
func (a *area) count(s Status) *int {
	switch s {
	case Held:
		return &a.Held
	case Paying:
		return &a.Paying
	case Sold:
		return &a.Sold
	}
	panic("ticket: no count for " + string(s))
}

type event struct {
	Name  string `json:"name"`
	Price int64  `json:"price"`
	Seats []seat `json:"seats,omitempty"`
	Areas []area `json:"areas,omitempty"`

	seatAt map[string]int
}

func (e *event) area(name string) *area {
	for i := range e.Areas {
		if e.Areas[i].Name == name {
			return &e.Areas[i]
		}
	}
	return nil
}

// session remembers a buyer's latest request, so that a retry gets the first
// answer again.
type session struct {
	Num   uint64 `json:"n"`
	Reply Reply  `json:"r"`
}

// Office is the state of every event. It is not safe for concurrent use.
//
// Go visits maps in random order, so the maps here are only for lookups;
// anything visited in turn is a slice.
type Office struct {
	Bugs Bugs

	now      int64  // ticket time: the largest stamp so far
	lastID   uint64 // last order id given out
	events   []*event
	eventAt  map[string]*event
	orders   map[uint64]*Order
	sessions map[string]session

	held   []*Order // by deadline, then id
	paying []*Order // by id
}

func New() *Office {
	return &Office{
		eventAt:  map[string]*event{},
		orders:   map[uint64]*Order{},
		sessions: map[string]session{},
	}
}

// Now is ticket time: the largest stamp seen so far.
func (o *Office) Now() int64 { return o.now }

// NextDeadline is when the first hold runs out.
func (o *Office) NextDeadline() (int64, bool) {
	if len(o.held) == 0 {
		return 0, false
	}
	return o.held[0].Deadline, true
}

// Paying lists the orders waiting for a payment result, oldest first. The
// caller must not change them.
func (o *Office) Paying() []*Order { return o.paying }

// Apply runs one committed command.
func (o *Office) Apply(c Command) Reply {
	o.now = max(o.now, c.Stamp)
	if o.Bugs.LocalClock != nil {
		o.expire(o.Bugs.LocalClock())
	}
	switch c.Op {
	case OpConfirm:
		return o.settle(c.Order, Sold)
	case OpDecline:
		return o.settle(c.Order, Declined)
	case OpExpire:
		return Reply{Code: OK, Ended: o.expire(o.now)}
	}

	if c.Buyer == "" || len(c.Buyer) > maxName || c.Num == 0 {
		return Reply{Code: Invalid}
	}
	if s := o.sessions[c.Buyer]; c.Num == s.Num {
		return s.Reply
	} else if c.Num < s.Num {
		return Reply{Code: Stale}
	}
	var r Reply
	switch c.Op {
	case OpCreateEvent:
		r = o.create(c.New)
	case OpHold:
		r = o.hold(c)
	case OpRelease:
		r = o.release(c)
	case OpCheckout:
		r = o.checkout(c)
	default:
		r = Reply{Code: Invalid}
	}
	o.sessions[c.Buyer] = session{c.Num, r}
	return r
}

func validName(s string) bool { return s != "" && len(s) <= maxName }

func (o *Office) create(spec *EventSpec) Reply {
	if spec == nil || !validName(spec.Name) || spec.Price < 0 ||
		len(spec.Seats)+len(spec.Areas) == 0 ||
		len(spec.Seats) > maxEventSeats || len(spec.Areas) > maxAreas {
		return Reply{Code: Invalid}
	}
	if o.eventAt[spec.Name] != nil {
		return Reply{Code: Exists}
	}
	e := &event{Name: spec.Name, Price: spec.Price}
	for _, name := range spec.Seats {
		e.Seats = append(e.Seats, seat{Name: name})
	}
	for _, a := range spec.Areas {
		if !validName(a.Name) || a.Capacity <= 0 || a.Capacity > maxCapacity || e.area(a.Name) != nil {
			return Reply{Code: Invalid}
		}
		e.Areas = append(e.Areas, area{Name: a.Name, Capacity: a.Capacity})
	}
	e.index()
	if len(e.seatAt) != len(e.Seats) || slices.ContainsFunc(spec.Seats, func(s string) bool { return !validName(s) }) {
		return Reply{Code: Invalid}
	}
	o.addEvent(e)
	return Reply{Code: OK}
}

func (e *event) index() {
	e.seatAt = make(map[string]int, len(e.Seats))
	for i := range e.Seats {
		e.seatAt[e.Seats[i].Name] = i
	}
}

func (o *Office) addEvent(e *event) {
	o.events = append(o.events, e)
	o.eventAt[e.Name] = e
}

func (o *Office) hold(c Command) Reply {
	n := len(c.Seats) + c.Qty
	if c.Qty < 0 || c.Qty > MaxSeats || n < 1 || n > MaxSeats || (c.Area == "") != (c.Qty == 0) || c.TTL <= 0 {
		return Reply{Code: Invalid}
	}
	e := o.eventAt[c.Event]
	if e == nil {
		return Reply{Code: NotFound}
	}

	// Look at every place before taking any: a hold is all or none.
	taken := false
	for i, name := range c.Seats {
		at, ok := e.seatAt[name]
		if !ok {
			return Reply{Code: NotFound}
		}
		if slices.Contains(c.Seats[:i], name) {
			return Reply{Code: Invalid}
		}
		if e.Seats[at].Status != "" {
			taken = true
		}
	}
	if c.Qty > 0 {
		a := e.area(c.Area)
		if a == nil {
			return Reply{Code: NotFound}
		}
		if a.free() < c.Qty {
			taken = true
		}
	}
	if taken {
		if o.Bugs.PartialHold {
			for _, name := range c.Seats {
				if s := &e.Seats[e.seatAt[name]]; s.Status == "" {
					s.Status = Held
				}
			}
		}
		return Reply{Code: Taken}
	}

	o.lastID++
	ord := &Order{
		ID: o.lastID, Buyer: c.Buyer, Event: c.Event,
		Seats: c.Seats, Area: c.Area, Qty: c.Qty,
		Status: Held, Deadline: o.now + c.TTL, Amount: e.Price * int64(n),
	}
	o.orders[ord.ID] = ord
	o.place(ord, "", Held)
	at, _ := slices.BinarySearchFunc(o.held, ord, byDeadline)
	o.held = slices.Insert(o.held, at, ord)
	return Reply{Code: OK, Order: ord.ID, Until: ord.Deadline}
}

func byDeadline(a, b *Order) int {
	return cmp.Or(cmp.Compare(a.Deadline, b.Deadline), cmp.Compare(a.ID, b.ID))
}

func byID(a, b *Order) int { return cmp.Compare(a.ID, b.ID) }

func remove(list []*Order, ord *Order, order func(a, b *Order) int) []*Order {
	at, ok := slices.BinarySearchFunc(list, ord, order)
	if !ok {
		panic(fmt.Sprintf("ticket: order %d is missing from its list", ord.ID))
	}
	return slices.Delete(list, at, at+1)
}

// place moves an order's seats and places between states. An empty status means
// available.
func (o *Office) place(ord *Order, from, to Status) {
	e := o.eventAt[ord.Event]
	for _, name := range ord.Seats {
		s := &e.Seats[e.seatAt[name]]
		s.Status, s.Order = to, ord.ID
		if to == "" {
			s.Order = 0
		}
	}
	if ord.Qty > 0 {
		a := e.area(ord.Area)
		if from != "" {
			*a.count(from) -= ord.Qty
		}
		if to != "" {
			*a.count(to) += ord.Qty
		}
	}
}

// find returns a buyer's order, or why it cannot be used.
func (o *Office) find(c Command) (*Order, Code) {
	ord := o.orders[c.Order]
	switch {
	case ord == nil && c.Order >= 1 && c.Order <= o.lastID:
		return nil, Ended
	case ord == nil:
		return nil, NotFound
	case ord.Buyer != c.Buyer:
		return nil, NotYours
	case ord.Status != Held:
		return nil, TooLate
	}
	return ord, OK
}

func (o *Office) release(c Command) Reply {
	ord, code := o.find(c)
	if code != OK {
		return Reply{Code: code}
	}
	o.end(ord)
	return Reply{Code: OK, Order: ord.ID}
}

// end forgets a hold and returns its seats.
func (o *Office) end(ord *Order) {
	o.held = remove(o.held, ord, byDeadline)
	o.place(ord, Held, "")
	delete(o.orders, ord.ID)
}

func (o *Office) checkout(c Command) Reply {
	ord, code := o.find(c)
	if code != OK {
		return Reply{Code: code}
	}
	if ord.Deadline <= o.now {
		return Reply{Code: Ended} // run out; an Expire is on its way
	}
	o.held = remove(o.held, ord, byDeadline)
	o.place(ord, Held, Paying)
	ord.Status, ord.Deadline = Paying, 0
	at, _ := slices.BinarySearchFunc(o.paying, ord, byID)
	o.paying = slices.Insert(o.paying, at, ord)
	return Reply{Code: OK, Order: ord.ID}
}

// settle records a payment result. A repeat of a result changes nothing.
func (o *Office) settle(id uint64, to Status) Reply {
	ord := o.orders[id]
	if ord == nil {
		return Reply{Code: NotFound}
	}
	if ord.Status != Paying {
		return Reply{Code: TooLate}
	}
	o.paying = remove(o.paying, ord, byID)
	if to == Sold {
		o.place(ord, Paying, Sold)
	} else {
		o.place(ord, Paying, "")
	}
	ord.Status = to
	return Reply{Code: OK, Order: id}
}

func (o *Office) expire(now int64) []uint64 {
	var ended []uint64
	for len(o.held) > 0 && o.held[0].Deadline <= now {
		ended = append(ended, o.held[0].ID)
		o.end(o.held[0])
	}
	return ended
}

// SeatMap returns a copy of an event's seats, or nil if there is no such event.
func (o *Office) SeatMap(name string) *SeatMap {
	e := o.eventAt[name]
	if e == nil {
		return nil
	}
	m := &SeatMap{
		Event: e.Name, Price: e.Price,
		Seats: make([]SeatView, 0, len(e.Seats)), Areas: make([]AreaView, 0, len(e.Areas)),
	}
	for _, s := range e.Seats {
		m.Seats = append(m.Seats, SeatView{s.Name, cmp.Or(s.Status, Available)})
	}
	for i := range e.Areas {
		a := &e.Areas[i]
		m.Areas = append(m.Areas, AreaView{a.Name, a.Capacity, a.free(), a.Held, a.Paying, a.Sold})
	}
	return m
}

// Order returns a copy of an order. Its code is Ended for a hold that was
// released or ran out.
func (o *Office) Order(id uint64) (*Order, Code) {
	ord := o.orders[id]
	switch {
	case ord != nil:
		c := *ord
		return &c, OK
	case id >= 1 && id <= o.lastID:
		return nil, Ended
	}
	return nil, NotFound
}

// Orders returns a copy of every order the office still knows, by id.
func (o *Office) Orders() []Order {
	var all []Order
	for _, id := range slices.Sorted(maps.Keys(o.orders)) {
		all = append(all, *o.orders[id])
	}
	return all
}

// saved is the snapshot format. encoding/json writes maps in key order, so
// equal states give equal bytes.
type saved struct {
	Now      int64              `json:"now"`
	LastID   uint64             `json:"last_id"`
	Events   []*event           `json:"events"`
	Orders   map[uint64]*Order  `json:"orders"`
	Sessions map[string]session `json:"sessions"`
}

// Snapshot returns the whole state as bytes.
func (o *Office) Snapshot() []byte {
	s := saved{o.now, o.lastID, o.events, o.orders, o.sessions}
	if o.Bugs.ForgetRequests {
		s.Sessions = nil
	}
	b, err := json.Marshal(s)
	if err != nil {
		panic(err) // only plain data in there
	}
	return b
}

// Restore replaces the whole state with a snapshot's.
func (o *Office) Restore(b []byte) error {
	var s saved
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("ticket: bad snapshot: %w", err)
	}
	n := New()
	n.Bugs, n.now, n.lastID = o.Bugs, s.Now, s.LastID
	for _, e := range s.Events {
		e.index()
		n.addEvent(e)
	}
	if s.Orders != nil {
		n.orders = s.Orders
	}
	if s.Sessions != nil {
		n.sessions = s.Sessions
	}
	for _, id := range slices.Sorted(maps.Keys(n.orders)) {
		switch ord := n.orders[id]; ord.Status {
		case Held:
			n.held = append(n.held, ord)
		case Paying:
			n.paying = append(n.paying, ord)
		}
	}
	slices.SortFunc(n.held, byDeadline)
	*o = *n
	return nil
}

// Check looks for a broken rule: a place with no owner or two, or an area
// beyond its capacity.
func (o *Office) Check() error {
	type key struct{ event, place string }
	owner := map[key]*Order{}
	counts := map[key]map[Status]int{}
	for _, id := range slices.Sorted(maps.Keys(o.orders)) {
		ord := o.orders[id]
		if ord.Status == Declined {
			continue
		}
		for _, name := range ord.Seats {
			k := key{ord.Event, name}
			if first := owner[k]; first != nil {
				return fmt.Errorf("seat %s of %s belongs to orders %d and %d", name, ord.Event, first.ID, id)
			}
			owner[k] = ord
		}
		if ord.Qty > 0 {
			k := key{ord.Event, ord.Area}
			if counts[k] == nil {
				counts[k] = map[Status]int{}
			}
			counts[k][ord.Status] += ord.Qty
		}
	}
	for _, e := range o.events {
		for _, s := range e.Seats {
			ord := owner[key{e.Name, s.Name}]
			switch {
			case ord == nil && s.Status != "":
				return fmt.Errorf("seat %s of %s is %s but has no order", s.Name, e.Name, s.Status)
			case ord != nil && (s.Status != ord.Status || s.Order != ord.ID):
				return fmt.Errorf("seat %s of %s is %q for order %d; order %d says %s", s.Name, e.Name, s.Status, s.Order, ord.ID, ord.Status)
			}
		}
		for i := range e.Areas {
			a := &e.Areas[i]
			c := counts[key{e.Name, a.Name}]
			if a.Held != c[Held] || a.Paying != c[Paying] || a.Sold != c[Sold] {
				return fmt.Errorf("area %s of %s does not add up: %+v, orders say %v", a.Name, e.Name, *a, c)
			}
			if a.free() < 0 {
				return fmt.Errorf("area %s of %s is over capacity: %+v", a.Name, e.Name, *a)
			}
		}
	}
	return nil
}

package ticket

import (
	"bytes"
	"reflect"
	"testing"
)

// desk applies commands with increasing request numbers.
type desk struct {
	*Office
	t   *testing.T
	num uint64
}

func newDesk(t *testing.T) *desk {
	d := &desk{Office: New(), t: t}
	d.do("admin", OK, Command{Op: OpCreateEvent, New: &EventSpec{
		Name: "opera", Price: 50, Seats: []string{"A1", "A2", "A3"}, Areas: []AreaSpec{{"floor", 3}},
	}})
	return d
}

func (d *desk) do(buyer string, want Code, c Command) Reply {
	d.t.Helper()
	d.num++
	c.Buyer, c.Num = buyer, d.num
	if c.Op == OpHold {
		c.Event, c.TTL = "opera", 100
	}
	r := d.Apply(c)
	if r.Code != want {
		d.t.Fatalf("%+v answered %q, want %q", c, r.Code, want)
	}
	if err := d.Check(); err != nil {
		d.t.Fatal(err)
	}
	return r
}

func (d *desk) seats(want ...Status) {
	d.t.Helper()
	for i, s := range d.SeatMap("opera").Seats {
		if s.Status != want[i] {
			d.t.Fatalf("seat %s is %s, want %s", s.Name, s.Status, want[i])
		}
	}
}

func TestSale(t *testing.T) {
	d := newDesk(t)
	h := d.do("ann", OK, Command{Op: OpHold, Seats: []string{"A1", "A2"}, Area: "floor", Qty: 2})
	d.do("bob", Taken, Command{Op: OpHold, Seats: []string{"A3", "A2"}})
	d.do("bob", Taken, Command{Op: OpHold, Seats: []string{"A3"}, Area: "floor", Qty: 2})
	d.seats(Held, Held, Available) // all or none

	d.do("bob", NotYours, Command{Op: OpCheckout, Order: h.Order})
	d.do("ann", OK, Command{Op: OpCheckout, Order: h.Order, Stamp: 99})
	d.do("ann", TooLate, Command{Op: OpRelease, Order: h.Order})
	d.Apply(Command{Op: OpExpire, Stamp: 5000}) // paying has no timer
	d.seats(Paying, Paying, Available)

	d.Apply(Command{Op: OpConfirm, Order: h.Order})
	if r := d.Apply(Command{Op: OpDecline, Order: h.Order}); r.Code != TooLate {
		t.Fatalf("declining a sold order answered %q", r.Code)
	}
	d.seats(Sold, Sold, Available)
	if o, _ := d.Order(h.Order); o.Status != Sold || o.Amount != 200 {
		t.Fatalf("order is %+v", o)
	}
	if a := d.SeatMap("opera").Areas[0]; a.Sold != 2 || a.Available != 1 {
		t.Fatalf("floor is %+v", a)
	}
}

func TestDeclineReturnsSeats(t *testing.T) {
	d := newDesk(t)
	h := d.do("ann", OK, Command{Op: OpHold, Seats: []string{"A1"}})
	d.do("ann", OK, Command{Op: OpCheckout, Order: h.Order})
	d.Apply(Command{Op: OpDecline, Order: h.Order})
	d.seats(Available, Available, Available)
	d.do("bob", OK, Command{Op: OpHold, Seats: []string{"A1"}})
}

func TestExpiry(t *testing.T) {
	d := newDesk(t)
	h := d.do("ann", OK, Command{Op: OpHold, Seats: []string{"A1"}, Stamp: 1000})
	d.do("bob", OK, Command{Op: OpHold, Seats: []string{"A2"}, Stamp: 900}) // a slower leader
	if d.Now() != 1000 {
		t.Fatalf("ticket time went back to %d", d.Now())
	}
	if r := d.Apply(Command{Op: OpExpire, Stamp: 1099}); r.Ended != nil {
		t.Fatalf("ended %v early", r.Ended)
	}
	// Run out, but not yet returned: only an Expire returns seats.
	d.do("ann", Ended, Command{Op: OpCheckout, Order: h.Order, Stamp: 1100})
	d.seats(Held, Held, Available)
	if r := d.Apply(Command{Op: OpExpire, Stamp: 1100}); !reflect.DeepEqual(r.Ended, []uint64{1, 2}) {
		t.Fatalf("ended %v", r.Ended)
	}
	d.seats(Available, Available, Available)
	d.do("ann", Ended, Command{Op: OpCheckout, Order: h.Order})
	d.do("ann", NotFound, Command{Op: OpCheckout, Order: 99})
}

func TestRetries(t *testing.T) {
	d := newDesk(t)
	c := Command{Op: OpHold, Buyer: "ann", Num: 10, Event: "opera", TTL: 100, Area: "floor", Qty: 1}
	first := d.Apply(c)
	if again := d.Apply(c); !reflect.DeepEqual(first, again) {
		t.Fatalf("retry answered %+v, first %+v", again, first)
	}

	// A copy restored from a snapshot must recognise the retry as well.
	restored := New()
	if err := restored.Restore(d.Snapshot()); err != nil {
		t.Fatal(err)
	}
	if again := restored.Apply(c); !reflect.DeepEqual(first, again) {
		t.Fatalf("retry after restore answered %+v, first %+v", again, first)
	}
	if !bytes.Equal(restored.Snapshot(), d.Snapshot()) {
		t.Fatal("a restored office differs from the original")
	}
	if a := d.SeatMap("opera").Areas[0]; a.Held != 1 {
		t.Fatalf("retries took %d places", a.Held)
	}
	c.Num = 9
	if r := d.Apply(c); r.Code != Stale {
		t.Fatalf("an older request answered %q", r.Code)
	}
}

func TestInvalid(t *testing.T) {
	d := newDesk(t)
	for _, c := range []Command{
		{},
		{Seats: []string{"A1", "A1"}},
		{Area: "floor", Qty: -1, Seats: []string{"A1", "A2"}},
		{Area: "floor", Qty: 9},
		{Qty: 1},
		{Area: "floor", Seats: []string{"A1"}},
	} {
		c.Op = OpHold
		d.do("ann", Invalid, c)
	}
	d.do("ann", NotFound, Command{Op: OpHold, Seats: []string{"Z9"}})
	d.do("ann", NotFound, Command{Op: OpHold, Area: "roof", Qty: 1})
	for _, s := range []*EventSpec{
		nil,
		{Name: "x"},
		{Seats: []string{"A1"}},
		{Name: "x", Seats: []string{"A1", "A1"}},
		{Name: "x", Seats: []string{""}},
		{Name: "x", Areas: []AreaSpec{{"floor", 0}}},
		{Name: "x", Areas: []AreaSpec{{"floor", 1}, {"floor", 1}}},
	} {
		d.do("admin", Invalid, Command{Op: OpCreateEvent, New: s})
	}
	d.do("admin", Exists, Command{Op: OpCreateEvent, New: &EventSpec{Name: "opera", Seats: []string{"A1"}}})
	d.seats(Available, Available, Available)
}

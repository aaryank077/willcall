package ticket

import (
	"fmt"
	"maps"
	"slices"

	"github.com/aaryank077/willcall/internal/wire"
)

// A snapshot is written by hand, not as JSON, because the node can do nothing
// else meanwhile: a pause longer than an election timeout costs it the lead.
// Everything goes out in a fixed order, so equal states give equal bytes.

const snapshotVersion = 1

// statuses gives each status its number in a snapshot.
var statuses = [...]Status{"", Held, Paying, Sold, Declined}

func appendStatus(b []byte, s Status) []byte {
	return append(b, byte(slices.Index(statuses[:], s)))
}

func readStatus(d *wire.Decoder) (Status, error) {
	if i := int(d.Byte()); i < len(statuses) {
		return statuses[i], nil
	}
	return "", wire.ErrMalformed
}

// Snapshot returns the whole state as bytes.
func (o *Office) Snapshot() []byte {
	b := make([]byte, 0, 256+64*len(o.orders)+64*len(o.sessionList))
	num := func(v uint64) { b = wire.AppendUint(b, v) }
	str := func(s string) { b = wire.AppendBytes(b, s) }

	num(snapshotVersion)
	num(uint64(o.now))
	num(o.lastID)

	num(uint64(len(o.events)))
	for _, e := range o.events {
		str(e.Name)
		num(uint64(e.Price))
		num(uint64(len(e.Seats)))
		for _, s := range e.Seats {
			str(s.Name)
			b = appendStatus(b, s.Status)
			num(s.Order)
		}
		num(uint64(len(e.Areas)))
		for _, a := range e.Areas {
			str(a.Name)
			for _, n := range [...]int{a.Capacity, a.Held, a.Paying, a.Sold} {
				num(uint64(n))
			}
		}
	}

	num(uint64(len(o.orders)))
	for _, id := range slices.Sorted(maps.Keys(o.orders)) {
		ord := o.orders[id]
		num(id)
		str(ord.Buyer)
		str(ord.Event)
		num(uint64(len(ord.Seats)))
		for _, s := range ord.Seats {
			str(s)
		}
		str(ord.Area)
		num(uint64(ord.Qty))
		b = appendStatus(b, ord.Status)
		num(uint64(ord.Deadline))
		num(uint64(ord.Amount))
	}

	sessions := o.sessionList
	if o.Bugs.ForgetRequests {
		sessions = nil
	}
	num(uint64(len(sessions)))
	for _, s := range sessions {
		str(s.buyer)
		num(s.Num)
		str(string(s.Reply.Code))
		num(s.Reply.Order)
		num(uint64(s.Reply.Until)) // Ended is only for Expire, which no buyer sends
	}
	return b
}

// Restore replaces the whole state with a snapshot's.
func (o *Office) Restore(b []byte) error {
	n, err := restore(b)
	if err != nil {
		return fmt.Errorf("ticket: bad snapshot: %w", err)
	}
	n.Bugs = o.Bugs
	*o = *n
	return nil
}

func restore(b []byte) (*Office, error) {
	d := wire.NewDecoder(b)
	if v := d.Uint(); v != snapshotVersion {
		return nil, fmt.Errorf("version %d", v)
	}
	n := New()
	n.now, n.lastID = int64(d.Uint()), d.Uint()
	var err error

	for range d.Count() {
		e := &event{Name: d.String(), Price: int64(d.Uint())}
		for range d.Count() {
			s := seat{Name: d.String()}
			if s.Status, err = readStatus(d); err != nil {
				return nil, err
			}
			s.Order = d.Uint()
			e.Seats = append(e.Seats, s)
		}
		for range d.Count() {
			e.Areas = append(e.Areas, area{
				Name: d.String(), Capacity: int(d.Uint()),
				Held: int(d.Uint()), Paying: int(d.Uint()), Sold: int(d.Uint()),
			})
		}
		e.index()
		n.addEvent(e)
	}

	for range d.Count() {
		ord := &Order{ID: d.Uint(), Buyer: d.String(), Event: d.String()}
		for range d.Count() {
			ord.Seats = append(ord.Seats, d.String())
		}
		ord.Area, ord.Qty = d.String(), int(d.Uint())
		if ord.Status, err = readStatus(d); err != nil {
			return nil, err
		}
		ord.Deadline, ord.Amount = int64(d.Uint()), int64(d.Uint())
		n.orders[ord.ID] = ord
		switch ord.Status { // orders come by id, as paying wants them
		case Held:
			n.held = append(n.held, ord)
		case Paying:
			n.paying = append(n.paying, ord)
		}
	}
	slices.SortFunc(n.held, byDeadline)

	for range d.Count() {
		n.addSession(&session{
			buyer: d.String(), Num: d.Uint(),
			Reply: Reply{Code: Code(d.String()), Order: d.Uint(), Until: int64(d.Uint())},
		})
	}
	return n, d.Finish()
}

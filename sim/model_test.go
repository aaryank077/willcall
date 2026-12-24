package sim

import (
	"hash/maphash"
	"math"
	"slices"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/aaryank077/willcall/ticket"
)

// The model is a second, much simpler ticket office for one event, written
// apart from package ticket. Porcupine searches for an order of the history that
// this office would have answered the same way.

// modelState is every order that was not released or run out, by id. It is
// never changed in place.
type modelState []modelOrder

type modelOrder struct {
	id     uint64
	seats  uint8 // bit i is the event's i-th seat
	qty    int
	status ticket.Status
}

type modelEvent struct {
	seats    []string
	capacity int
}

func (m modelEvent) mask(seats []string) (bits uint8) {
	for _, s := range seats {
		bits |= 1 << slices.Index(m.seats, s)
	}
	return bits
}

func (s modelState) find(id uint64) (int, ticket.Status) {
	for i, o := range s {
		if o.id == id {
			return i, o.status
		}
	}
	return -1, ""
}

func (s modelState) with(i int, status ticket.Status) modelState {
	s = slices.Clone(s)
	if s[i].status = status; status == ticket.Declined {
		s[i].seats, s[i].qty = 0, 0
	}
	return s
}

func (s modelState) without(i int) modelState { return slices.Delete(slices.Clone(s), i, i+1) }

func (m modelEvent) step(state, input, _ any) (bool, any) {
	s, op := state.(modelState), input.(Op)
	code := op.Reply.Code
	if !op.Answered && code != ticket.OK {
		return true, s // never took effect, or was refused
	}
	i, status := s.find(op.Order)
	switch op.Kind {
	case Hold:
		var used uint8
		places := 0
		for _, o := range s {
			used |= o.seats
			places += o.qty
		}
		want := m.mask(op.Seats)
		fits := used&want == 0 && places+op.Qty <= m.capacity
		if code == ticket.Taken {
			return !fits, s
		}
		if _, exists := s.find(op.Reply.Order); code != ticket.OK || !fits || exists != "" {
			return false, s
		}
		s = append(slices.Clone(s), modelOrder{op.Reply.Order, want, op.Qty, ticket.Held})
		slices.SortFunc(s, func(a, b modelOrder) int { return int(a.id) - int(b.id) })
		return true, s
	case Release, Checkout:
		switch code {
		case ticket.OK:
			if status != ticket.Held {
				return false, s
			}
			if op.Kind == Release {
				return true, s.without(i)
			}
			return true, s.with(i, ticket.Paying)
		case ticket.Ended:
			// A checkout may find a hold run out just before it is returned.
			return status == "" || status == ticket.Held && op.Kind == Checkout, s
		case ticket.TooLate:
			return status != "" && status != ticket.Held, s
		}
		return false, s
	case Expired:
		if status != ticket.Held {
			return false, s
		}
		return true, s.without(i)
	case Confirmed, Rejected:
		if status != ticket.Paying {
			return false, s
		}
		if op.Kind == Confirmed {
			return true, s.with(i, ticket.Sold)
		}
		return true, s.with(i, ticket.Declined)
	case ReadOrder:
		return op.Status == status, s
	case ReadMap:
		return m.matches(s, op.Map), s
	}
	return false, s
}

func (m modelEvent) matches(s modelState, got *ticket.SeatMap) bool {
	if got == nil || len(got.Seats) != len(m.seats) || len(got.Areas) != 1 {
		return false
	}
	for i, seat := range got.Seats {
		want := ticket.Available
		for _, o := range s {
			if o.seats&(1<<i) != 0 {
				want = o.status
			}
		}
		if seat.Status != want {
			return false
		}
	}
	places := map[ticket.Status]int{}
	for _, o := range s {
		places[o.status] += o.qty
	}
	a := got.Areas[0]
	return a.Held == places[ticket.Held] && a.Paying == places[ticket.Paying] && a.Sold == places[ticket.Sold] &&
		a.Available == m.capacity-a.Held-a.Paying-a.Sold
}

var hashSeed = maphash.MakeSeed()

// linearizable checks each event's history on its own.
func linearizable(r Result, timeout time.Duration) porcupine.CheckResult {
	m := modelEvent{r.Seats, r.Capacity}
	model := porcupine.Model{
		Init:  func() any { return modelState(nil) },
		Step:  m.step,
		Equal: func(a, b any) bool { return slices.Equal(a.(modelState), b.(modelState)) },
		Hash: func(s any) uint64 {
			var h maphash.Hash
			h.SetSeed(hashSeed)
			for _, o := range s.(modelState) {
				maphash.WriteComparable(&h, o)
			}
			return h.Sum64()
		},
	}
	byEvent := map[string][]porcupine.Operation{}
	for _, op := range r.History {
		if !op.Answered {
			if op.Kind == ReadMap || op.Kind == ReadOrder {
				continue // nobody saw the answer
			}
			op.Return = math.MaxInt64
		}
		byEvent[op.Event] = append(byEvent[op.Event], porcupine.Operation{
			ClientId: op.Buyer, Input: op, Call: op.Call, Return: op.Return,
		})
	}
	result := porcupine.Ok
	for _, history := range byEvent {
		switch porcupine.CheckOperationsTimeout(model, history, timeout) {
		case porcupine.Illegal:
			return porcupine.Illegal
		case porcupine.Unknown:
			result = porcupine.Unknown
		}
	}
	return result
}

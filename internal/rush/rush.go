package rush

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aaryank077/willcall/internal/payment"
	"github.com/aaryank077/willcall/ticket"
)

// Sale describes an on-sale rush.
type Sale struct {
	Event  string
	Rows   int
	PerRow int
	Buyers int
	Arrive time.Duration // buyers turn up at random over this long
	Think  time.Duration // longest pause between a buyer's steps
}

// Purchase is what a buyer was told they own.
type Purchase struct {
	Order uint64
	Buyer string
	Seats []string
}

// Outcome is what the crowd saw.
type Outcome struct {
	Purchases []Purchase
	Arrived   int64 // buyers who turned up before it sold out
	Holds     int64 // holds granted
	Refused   int64 // holds refused because a seat had gone
	Declined  int64 // payments declined
	Lapsed    int64 // holds that ran out before checkout
	Took      time.Duration
}

// Run creates the event and lets the crowd at it until every seat is sold.
func (s Sale) Run(ctx context.Context, c *Client) (Outcome, error) {
	spec := ticket.EventSpec{Name: s.Event, Price: 4500}
	for r := range s.Rows {
		for n := range s.PerRow {
			spec.Seats = append(spec.Seats, fmt.Sprintf("%c%d", 'A'+r, n+1))
		}
	}
	admin := &Buyer{Client: c, Name: "box office for " + s.Event}
	if r, err := admin.Create(ctx, spec); err != nil {
		return Outcome{}, err
	} else if r.Code != ticket.OK {
		return Outcome{}, fmt.Errorf("creating %s: %s", s.Event, r.Code)
	}

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	soldOut := errors.New("sold out")
	var out Outcome
	var mu sync.Mutex
	start := time.Now()

	// The crowd looks at one shared copy of the seat map, a moment old, as
	// people looking at a web page would. Holds settle who really gets a seat.
	var free atomic.Pointer[[]string]
	free.Store(&spec.Seats)
	go func() {
		for ctx.Err() == nil {
			m, code, err := c.SeatMap(ctx, s.Event)
			if err != nil || code != ticket.OK {
				cancel(fmt.Errorf("reading the seat map: %s %v", code, err))
				return
			}
			var names []string
			sold := 0
			for _, seat := range m.Seats {
				switch seat.Status {
				case ticket.Available:
					names = append(names, seat.Name)
				case ticket.Sold:
					sold++
				}
			}
			free.Store(&names)
			if sold == len(m.Seats) {
				cancel(soldOut)
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
	}()

	pause := func(most time.Duration) bool {
		select {
		case <-ctx.Done():
			return false
		case <-time.After(rand.N(most + 1)):
			return true
		}
	}
	buy := func(b *Buyer) error {
		for pause(s.Think) {
			seats := *free.Load()
			if len(seats) == 0 {
				continue
			}
			want := pickSeats(seats, 1+rand.IntN(4))
			r, err := b.Hold(ctx, s.Event, want, "", 0)
			if err != nil {
				return err
			}
			if r.Code == ticket.Taken {
				atomic.AddInt64(&out.Refused, 1)
				continue
			} else if r.Code != ticket.OK {
				return fmt.Errorf("%s: hold answered %s", b.Name, r.Code)
			}
			atomic.AddInt64(&out.Holds, 1)
			id := r.Order
			if !pause(s.Think) {
				return nil
			}
			switch roll := rand.Float64(); {
			case roll < 0.05:
				return nil // wanders off; the hold runs out by itself
			case roll < 0.10:
				if _, err := b.Release(ctx, id); err != nil {
					return err
				}
				continue
			}
			if r, err = b.Checkout(ctx, id); err != nil {
				return err
			} else if r.Code == ticket.Ended {
				atomic.AddInt64(&out.Lapsed, 1)
				continue
			} else if r.Code != ticket.OK {
				return fmt.Errorf("%s: checkout answered %s", b.Name, r.Code)
			}
			for {
				o, code, err := c.Order(ctx, id)
				if err != nil {
					return err
				} else if code != ticket.OK {
					return fmt.Errorf("%s: order %d answered %s after checkout", b.Name, id, code)
				}
				if o.Status == ticket.Sold {
					mu.Lock()
					out.Purchases = append(out.Purchases, Purchase{id, b.Name, want})
					mu.Unlock()
					return nil
				} else if o.Status == ticket.Declined {
					atomic.AddInt64(&out.Declined, 1)
					break
				}
				if !pause(200 * time.Millisecond) {
					return nil
				}
			}
		}
		return nil
	}
	var wg sync.WaitGroup
	for i := range s.Buyers {
		wg.Go(func() {
			if !pause(s.Arrive) {
				return
			}
			atomic.AddInt64(&out.Arrived, 1)
			b := &Buyer{Client: c, Name: fmt.Sprintf("%s buyer %d", s.Event, i+1)}
			if err := buy(b); err != nil && ctx.Err() == nil {
				cancel(err)
			}
		})
	}
	wg.Wait()
	<-ctx.Done()
	out.Took = time.Since(start)
	if err := context.Cause(ctx); err != soldOut {
		return out, err
	}
	return out, nil
}

// pickSeats takes up to n neighbouring entries from the free list.
func pickSeats(free []string, n int) []string {
	at := rand.IntN(len(free))
	return slices.Clone(free[at:min(at+n, len(free))])
}

// Report is the audit's count.
type Report struct {
	Seats, Sold, SoldTwice int
	Orders, Charges        int
	RepeatedCharges        int // the same key presented again, and not charged again
}

func (r Report) String() string {
	return fmt.Sprintf("%d of %d seats sold, %d sold twice; %d orders, %d charges, %d repeated requests for payment",
		r.Sold, r.Seats, r.SoldTwice, r.Orders, r.Charges, r.RepeatedCharges)
}

// Audit goes over every order from the outside and compares the seat map, the
// buyers' tickets and the payment ledger. Any mismatch is an error.
func Audit(ctx context.Context, c *Client, pay *payment.Client, event string, bought []Purchase) (Report, error) {
	var rep Report
	m, code, err := c.SeatMap(ctx, event)
	if err != nil || code != ticket.OK {
		return rep, fmt.Errorf("seat map: %s %v", code, err)
	}
	rep.Seats = len(m.Seats)
	for _, s := range m.Seats {
		if s.Status == ticket.Sold {
			rep.Sold++
		}
	}

	orders := map[uint64]*ticket.Order{}
	owner := map[string]uint64{}
	var problems []error
	complain := func(format string, args ...any) { problems = append(problems, fmt.Errorf(format, args...)) }
	for id := uint64(1); ; id++ {
		o, code, err := c.Order(ctx, id)
		if err != nil {
			return rep, err
		}
		if code == ticket.NotFound {
			break // past the last id
		}
		if code != ticket.OK || o.Event != event {
			continue
		}
		orders[id] = o
		if o.Status != ticket.Sold {
			continue
		}
		rep.Orders++
		for _, s := range o.Seats {
			if first := owner[s]; first != 0 {
				rep.SoldTwice++
				complain("seat %s sold to orders %d and %d", s, first, id)
			}
			owner[s] = id
		}
	}
	if len(owner) != rep.Sold {
		complain("the map shows %d seats sold, orders add up to %d", rep.Sold, len(owner))
	}
	for _, p := range bought {
		if o := orders[p.Order]; o == nil || o.Status != ticket.Sold || o.Buyer != p.Buyer || !slices.Equal(o.Seats, p.Seats) {
			complain("%s was told they own %v in order %d, but it is %+v", p.Buyer, p.Seats, p.Order, o)
		}
	}

	ledger, err := pay.Ledger()
	if err != nil {
		return rep, err
	}
	charged := map[uint64]int{}
	for _, e := range ledger {
		o := orders[e.Order]
		if o == nil {
			continue // another event's
		}
		rep.RepeatedCharges += e.Asked - 1
		if e.Approved {
			rep.Charges++
			charged[e.Order]++
			if e.Amount != o.Amount {
				complain("order %d costs %d but %d was charged", o.ID, o.Amount, e.Amount)
			}
		}
	}
	for id, o := range orders {
		if n := charged[id]; o.Status == ticket.Sold && n != 1 || o.Status != ticket.Sold && n != 0 {
			complain("order %d is %s but was charged %d times", id, o.Status, n)
		}
	}
	return rep, errors.Join(problems...)
}

// Package ticket is the ticket office: seats, holds, orders and expiry.
//
// An Office is a plain state machine. Every node applies the same commands in
// the same order from one goroutine, so there are no locks, and time comes only
// from the stamps inside the commands, never from a clock.
package ticket

// MaxSeats is the most seats one hold may take.
const MaxSeats = 8

// Limits on a new event keep one command, and one snapshot, to a sane size.
const (
	maxName       = 64
	maxEventSeats = 100_000
	maxAreas      = 100
	maxCapacity   = 100_000_000
)

type Op string

const (
	OpCreateEvent Op = "create"
	OpHold        Op = "hold"
	OpRelease     Op = "release"
	OpCheckout    Op = "checkout"
	// Only the leader proposes these.
	OpConfirm Op = "confirm"
	OpDecline Op = "decline"
	OpExpire  Op = "expire"
)

// Command is one entry of the replicated log.
type Command struct {
	Op Op `json:"op"`
	// Stamp is the leader's clock, in milliseconds, when it proposed this.
	Stamp int64 `json:"t"`

	// Buyer and Num identify a request, so a retry is recognised. A buyer
	// numbers its requests upwards and has one outstanding at a time.
	Buyer string `json:"b,omitempty"`
	Num   uint64 `json:"n,omitempty"`

	Event string     `json:"e,omitempty"`
	New   *EventSpec `json:"new,omitempty"` // create
	Seats []string   `json:"s,omitempty"`   // hold
	Area  string     `json:"a,omitempty"`   // hold: general admission
	Qty   int        `json:"q,omitempty"`   // hold: places in Area
	TTL   int64      `json:"ttl,omitempty"` // hold: lifetime in ms, set by the leader
	Order uint64     `json:"o,omitempty"`   // release, checkout, confirm, decline
}

// EventSpec describes a new event. It has seats, areas, or both.
type EventSpec struct {
	Name  string     `json:"name"`
	Price int64      `json:"price"` // per place, in cents
	Seats []string   `json:"seats,omitempty"`
	Areas []AreaSpec `json:"areas,omitempty"`
}

type AreaSpec struct {
	Name     string `json:"name"`
	Capacity int    `json:"capacity"`
}

// Code says how a command went.
type Code string

const (
	OK       Code = "ok"
	Invalid  Code = "invalid"   // malformed request
	Exists   Code = "exists"    // event name already used
	NotFound Code = "not_found" // no such event, seat, area or order
	Taken    Code = "taken"     // at least one place is unavailable; none were taken
	NotYours Code = "not_yours" // the order belongs to another buyer
	Ended    Code = "ended"     // the hold was released or ran out
	TooLate  Code = "too_late"  // the order is already past this step
	Stale    Code = "stale"     // a later request from this buyer was already handled
)

// Reply is the result of a command. It is stored for retries.
type Reply struct {
	Code  Code   `json:"code"`
	Order uint64 `json:"order,omitempty"`
	// Until is when a new hold runs out, in ticket time.
	Until int64 `json:"until,omitempty"`
	// Ended lists the holds an Expire returned.
	Ended []uint64 `json:"ended,omitempty"`
}

// Status is where a seat or an order is in its life.
type Status string

const (
	Available Status = "available" // seats only
	Held      Status = "held"
	Paying    Status = "paying"
	Sold      Status = "sold"
	Declined  Status = "declined" // orders only
)

// Order is a hold and everything that follows from it. Its id doubles as the
// payment service's idempotency key. Holds that are released or run out are
// forgotten; orders that reached payment are kept.
type Order struct {
	ID       uint64   `json:"id"`
	Buyer    string   `json:"buyer"`
	Event    string   `json:"event"`
	Seats    []string `json:"seats,omitempty"`
	Area     string   `json:"area,omitempty"`
	Qty      int      `json:"qty,omitempty"`
	Status   Status   `json:"status"`
	Deadline int64    `json:"deadline,omitempty"` // while held, in ticket time
	Amount   int64    `json:"amount"`             // in cents
}

// SeatMap is one consistent view of an event.
type SeatMap struct {
	Event string     `json:"event"`
	Price int64      `json:"price"`
	Seats []SeatView `json:"seats"`
	Areas []AreaView `json:"areas"`
}

type SeatView struct {
	Name   string `json:"name"`
	Status Status `json:"status"`
}

type AreaView struct {
	Name      string `json:"name"`
	Capacity  int    `json:"capacity"`
	Available int    `json:"available"`
	Held      int    `json:"held"`
	Paying    int    `json:"paying"`
	Sold      int    `json:"sold"`
}

// Bugs switches on deliberate mistakes so that tests can prove they would be
// noticed. No command sets these.
type Bugs struct {
	ForgetRequests bool         // leave request numbers out of snapshots
	PartialHold    bool         // keep the free seats when a hold fails
	LocalClock     func() int64 // expire holds by this clock, not by the stamps
}

// Package server runs one node for real: TCP to the other nodes, HTTP to
// buyers, files on disk and the system clock.
//
// One goroutine owns the node. Everything else hands it closures through the
// inbox, so the node's code stays as single-threaded as it is in the simulator.
package server

import (
	"log"
	"maps"
	"math/rand/v2"
	"net"
	"net/http"
	"slices"
	"sync/atomic"
	"time"

	"github.com/aaryank077/willcall/internal/payment"
	"github.com/aaryank077/willcall/node"
	"github.com/aaryank077/willcall/raft"
	"github.com/aaryank077/willcall/storage"
)

// Config describes one server.
type Config struct {
	ID    int
	Peers map[int]string // node id -> host:port for the other nodes
	Web   map[int]string // node id -> host:port for buyers
	Dir   string

	Payments      string // base URL of the payment service
	Hold          time.Duration
	SnapshotEvery int
	// Group lets one fsync cover every request that is waiting. Without it
	// each entry gets its own; that is only useful for comparison.
	Group bool
}

const (
	inboxLen  = 4096
	groupSize = 1024 // most inputs handled between two flushes
)

// Status is what a node knows about itself. It may be out of date.
type Status struct {
	ID       int            `json:"id"`
	Role     string         `json:"role"`
	Term     uint64         `json:"term"`
	Leader   int            `json:"leader"`
	Commit   uint64         `json:"commit"`
	Applied  uint64         `json:"applied"`
	Last     uint64         `json:"last"`
	Snapshot uint64         `json:"snapshot"`
	Web      map[int]string `json:"web"`
}

type server struct {
	cfg    Config
	node   *node.Node
	inbox  chan func(*node.Node)
	links  map[int]*link
	pay    *payment.Client
	status atomic.Pointer[Status]

	// Owned by the loop goroutine.
	nextID  uint64
	waiting map[uint64]chan<- node.Result
}

// Run serves until something fails. A storage error is fatal on purpose: after
// a failed fsync nobody can say what is on disk.
func Run(cfg Config) error {
	s := &server{
		cfg:     cfg,
		inbox:   make(chan func(*node.Node), inboxLen),
		links:   map[int]*link{},
		pay:     payment.NewClient(cfg.Payments),
		waiting: map[uint64]chan<- node.Result{},
	}
	dir, err := storage.OpenDir(cfg.Dir)
	if err != nil {
		return err
	}
	nodeCfg := node.Config{
		ID: cfg.ID, Nodes: slices.Sorted(maps.Keys(cfg.Peers)),
		Rand:       rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())),
		HoldMillis: cfg.Hold.Milliseconds(), SnapshotEvery: cfg.SnapshotEvery,
		PaymentRetry: 5000,
	}
	if !cfg.Group {
		nodeCfg.MaxEntries = 1
	}
	start := time.Now()
	if s.node, err = node.Open(nodeCfg, dir, s); err != nil {
		return err
	}
	log.Printf("node %d: opened %s in %v: snapshot to %d, log to %d", cfg.ID, cfg.Dir,
		time.Since(start).Round(time.Microsecond), s.node.Raft().Snapshot().Index, s.node.Raft().LastIndex())
	s.publish()

	ln, err := net.Listen("tcp", cfg.Peers[cfg.ID])
	if err != nil {
		return err
	}
	web, err := net.Listen("tcp", cfg.Web[cfg.ID])
	if err != nil {
		return err
	}
	for id, addr := range cfg.Peers {
		if id != cfg.ID {
			s.links[id] = newLink(addr)
		}
	}
	go receive(ln, func(m raft.Message) {
		if m.To == cfg.ID && s.links[m.From] != nil {
			s.inbox <- func(n *node.Node) { n.Receive(m) }
		}
	})
	failed := make(chan error, 2)
	go func() { failed <- http.Serve(web, s.routes()) }()
	go func() { failed <- s.loop() }()
	return <-failed
}

func (s *server) loop() error {
	ticker := time.NewTicker(node.TickMillis * time.Millisecond)
	defer ticker.Stop()
	limit := groupSize
	if !s.cfg.Group {
		limit = 1
	}
	for {
		select {
		case <-ticker.C:
			s.node.Tick(time.Now().UnixMilli())
		case fn := <-s.inbox:
			fn(s.node)
			for i := 1; i < limit && len(s.inbox) > 0; i++ {
				(<-s.inbox)(s.node)
			}
		}
		if err := s.node.Flush(); err != nil {
			return err
		}
		s.publish()
	}
}

func (s *server) publish() {
	r := s.node.Raft()
	s.status.Store(&Status{
		ID: s.cfg.ID, Role: r.Role().String(), Term: r.Term(), Leader: r.Leader(),
		Commit: r.Commit(), Applied: s.node.Applied(), Last: r.LastIndex(),
		Snapshot: r.Snapshot().Index, Web: s.cfg.Web,
	})
}

// ask hands a request to the node and waits for the answer.
func (s *server) ask(submit func(n *node.Node, id uint64), timeout time.Duration) node.Result {
	answer := make(chan node.Result, 1)
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	fn := func(n *node.Node) {
		s.nextID++
		s.waiting[s.nextID] = answer
		submit(n, s.nextID)
	}
	select {
	case s.inbox <- fn:
	case <-timer.C:
		return node.Result{Failure: node.Unknown}
	}
	select {
	case r := <-answer:
		return r
	case <-timer.C:
		// The node keeps the request until it is settled one way or another.
		return node.Result{Failure: node.Unknown, Leader: s.status.Load().Leader}
	}
}

// Send, Reply and Charge make server the node's Env.

func (s *server) Send(m raft.Message) { s.links[m.To].send(raft.EncodeMessage(m)) }

func (s *server) Reply(id uint64, r node.Result) {
	s.waiting[id] <- r
	delete(s.waiting, id)
}

func (s *server) Charge(c node.Charge) {
	go func() {
		approved, err := s.pay.Charge(c)
		if err != nil {
			log.Printf("order %d: payment: %v; will ask again", c.Order, err)
			return
		}
		s.inbox <- func(n *node.Node) { n.PaymentResult(c.Order, approved) }
	}()
}

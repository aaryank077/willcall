package server

import (
	_ "embed"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/aaryank077/willcall/node"
	"github.com/aaryank077/willcall/ticket"
)

//go:embed page.html
var page []byte

const (
	requestTimeout = 3 * time.Second
	maxBody        = 4 << 20
)

// Request is the JSON body of every write. Buyer and Num identify it: to retry,
// send the same pair again, to any node.
type Request struct {
	Buyer string `json:"buyer"`
	Num   uint64 `json:"num"`

	Event     string            `json:"event,omitempty"`      // hold
	Seats     []string          `json:"seats,omitempty"`      // hold
	Area      string            `json:"area,omitempty"`       // hold
	Qty       int               `json:"qty,omitempty"`        // hold
	CreateNew *ticket.EventSpec `json:"create_new,omitempty"` // new event
}

// Refusal is the body when this node could not answer.
type Refusal struct {
	Error     node.Failure `json:"error"`
	Leader    int          `json:"leader,omitempty"`
	LeaderWeb string       `json:"leader_web,omitempty"`
}

func (s *server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /events", s.write(ticket.OpCreateEvent))
	mux.HandleFunc("POST /holds", s.write(ticket.OpHold))
	mux.HandleFunc("POST /holds/{id}/release", s.write(ticket.OpRelease))
	mux.HandleFunc("POST /holds/{id}/checkout", s.write(ticket.OpCheckout))
	mux.HandleFunc("GET /events/{name}", func(w http.ResponseWriter, r *http.Request) {
		s.read(w, node.Query{Event: r.PathValue("name")})
	})
	mux.HandleFunc("GET /orders/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
		if err != nil {
			respond(w, http.StatusBadRequest, ticket.Reply{Code: ticket.Invalid})
			return
		}
		s.read(w, node.Query{Order: id})
	})
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		respond(w, http.StatusOK, s.status.Load())
	})
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(page)
	})
	return mux
}

func (s *server) write(op ticket.Op) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req Request
		c := ticket.Command{Op: op}
		err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody)).Decode(&req)
		if id := r.PathValue("id"); err == nil && id != "" {
			c.Order, err = strconv.ParseUint(id, 10, 64)
		}
		if err != nil {
			respond(w, http.StatusBadRequest, ticket.Reply{Code: ticket.Invalid})
			return
		}
		c.Buyer, c.Num = req.Buyer, req.Num
		switch op {
		case ticket.OpCreateEvent:
			c.New = req.CreateNew
		case ticket.OpHold:
			c.Event, c.Seats, c.Area, c.Qty = req.Event, req.Seats, req.Area, req.Qty
		}
		res := s.ask(func(n *node.Node, id uint64) { n.Write(id, c) }, requestTimeout)
		if !s.refused(w, res) {
			respond(w, statusOf(res.Reply.Code), res.Reply)
		}
	}
}

func (s *server) read(w http.ResponseWriter, q node.Query) {
	res := s.ask(func(n *node.Node, id uint64) { n.Read(id, q) }, requestTimeout)
	switch {
	case s.refused(w, res):
	case res.SeatMap != nil:
		respond(w, http.StatusOK, res.SeatMap)
	case res.Order != nil:
		respond(w, http.StatusOK, res.Order)
	default:
		respond(w, statusOf(res.Reply.Code), res.Reply)
	}
}

func (s *server) refused(w http.ResponseWriter, res node.Result) bool {
	if res.Failure == "" {
		return false
	}
	respond(w, http.StatusServiceUnavailable, Refusal{res.Failure, res.Leader, s.cfg.Web[res.Leader]})
	return true
}

func statusOf(c ticket.Code) int {
	switch c {
	case ticket.OK:
		return http.StatusOK
	case ticket.Invalid:
		return http.StatusBadRequest
	case ticket.NotFound:
		return http.StatusNotFound
	case ticket.NotYours:
		return http.StatusForbidden
	case ticket.Ended:
		return http.StatusGone
	}
	return http.StatusConflict // taken, exists, too_late, stale
}

func respond(w http.ResponseWriter, status int, body any) {
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Access-Control-Allow-Origin", "*") // the page asks every node
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(body)
}

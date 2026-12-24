// Package payment is a pretend payment service and its client.
//
// The service remembers its answer to every idempotency key, so asking twice
// with the same key never charges twice. It is a separate process because it
// has to outlive the ticket office's leader.
package payment

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"

	"github.com/aaryank077/willcall/node"
)

// Entry is one decided charge.
type Entry struct {
	node.Charge
	Approved bool `json:"approved"`
	Asked    int  `json:"asked"` // how often this key was presented
}

// Service answers POST /charge and GET /ledger.
type Service struct {
	DeclineRate        float64
	MinDelay, MaxDelay time.Duration

	mu     sync.Mutex
	ledger []*Entry
	byKey  map[string]*Entry
}

func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /charge", func(w http.ResponseWriter, r *http.Request) {
		var c node.Charge
		if err := json.NewDecoder(r.Body).Decode(&c); err != nil || c.Key == "" {
			http.Error(w, "bad charge", http.StatusBadRequest)
			return
		}
		approved := s.charge(c)
		// The answer is slow, not the decision: a caller that dies now has
		// still been charged.
		if spread := s.MaxDelay - s.MinDelay; spread > 0 {
			time.Sleep(s.MinDelay + rand.N(spread))
		} else {
			time.Sleep(s.MinDelay)
		}
		json.NewEncoder(w).Encode(approved)
	})
	mux.HandleFunc("GET /ledger", func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		json.NewEncoder(w).Encode(s.ledger)
	})
	return mux
}

func (s *Service) charge(c node.Charge) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.byKey[c.Key]
	if e == nil {
		if s.byKey == nil {
			s.byKey = map[string]*Entry{}
		}
		e = &Entry{Charge: c, Approved: rand.Float64() >= s.DeclineRate}
		s.byKey[c.Key] = e
		s.ledger = append(s.ledger, e)
	}
	e.Asked++
	return e.Approved
}

// Client talks to a Service.
type Client struct {
	url  string
	http http.Client
}

func NewClient(url string) *Client {
	return &Client{url, http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{MaxIdleConnsPerHost: 256},
	}}
}

// Charge asks for payment and returns whether it was approved.
func (c *Client) Charge(ch node.Charge) (approved bool, err error) {
	b, err := json.Marshal(ch)
	if err != nil {
		return false, err
	}
	resp, err := c.http.Post(c.url+"/charge", "application/json", bytes.NewReader(b))
	if err != nil {
		return false, err
	}
	return approved, decode(resp, &approved)
}

// Ledger lists every charge decided so far.
func (c *Client) Ledger() (entries []Entry, err error) {
	resp, err := c.http.Get(c.url + "/ledger")
	if err != nil {
		return nil, err
	}
	return entries, decode(resp, &entries)
}

func decode(resp *http.Response, to any) error {
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		io.Copy(io.Discard, resp.Body)
		return fmt.Errorf("payment service answered %s", resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(to)
}

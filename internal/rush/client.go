// Package rush plays the public: a client that survives failovers, a crowd of
// simulated buyers, and an audit of what was sold.
package rush

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/aaryank077/willcall/internal/server"
	"github.com/aaryank077/willcall/ticket"
)

// Client sends requests to whichever node leads. It is safe for concurrent use.
type Client struct {
	web     []string // host:port of every node
	leader  atomic.Pointer[string]
	http    http.Client
	Retries atomic.Int64
}

// NewClient talks to the nodes at these addresses over at most conns
// connections each.
func NewClient(web []string, conns int) *Client {
	c := &Client{web: web}
	c.http.Transport = &http.Transport{MaxIdleConnsPerHost: conns, MaxConnsPerHost: conns}
	c.leader.Store(&web[0])
	return c
}

// attemptTimeout is how long one node gets to answer.
const attemptTimeout = 2 * time.Second

// call repeats a request until a node gives a real answer, which is safe
// because writes carry a request number. The answer goes into reply if it is
// good, or else its code is returned.
func (c *Client) call(ctx context.Context, method, path string, body, reply any) (ticket.Code, error) {
	var b []byte
	if body != nil {
		var err error
		if b, err = json.Marshal(body); err != nil {
			return "", err
		}
	}
	for {
		host := c.leader.Load()
		code, hint, err := c.try(ctx, method, *host, path, b, reply)
		if code != "" {
			return code, nil
		}
		if ctx.Err() != nil {
			return "", fmt.Errorf("%s %s: %w (last: %v)", method, path, ctx.Err(), err)
		}
		c.Retries.Add(1)
		if hint == "" || hint == *host {
			hint = c.web[rand.IntN(len(c.web))]
		}
		c.leader.CompareAndSwap(host, &hint)
		time.Sleep(rand.N(10 * time.Millisecond))
	}
}

func (c *Client) try(ctx context.Context, method, host, path string, body []byte, reply any) (code ticket.Code, hint string, err error) {
	ctx, cancel := context.WithTimeout(ctx, attemptTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, "http://"+host+path, bytes.NewReader(body))
	if err != nil {
		return "", "", err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return "", "", err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", "", err
	}
	switch resp.StatusCode {
	case http.StatusOK:
		return ticket.OK, "", json.Unmarshal(b, reply)
	case http.StatusServiceUnavailable:
		var r server.Refusal
		json.Unmarshal(b, &r)
		return "", r.LeaderWeb, fmt.Errorf("%s: %s", host, r.Error)
	}
	var r ticket.Reply
	if err := json.Unmarshal(b, &r); err != nil || r.Code == "" {
		return "", "", fmt.Errorf("%s: %s", host, resp.Status)
	}
	return r.Code, "", nil
}

// SeatMap reads an event.
func (c *Client) SeatMap(ctx context.Context, event string) (*ticket.SeatMap, ticket.Code, error) {
	var m ticket.SeatMap
	code, err := c.call(ctx, "GET", "/events/"+url.PathEscape(event), nil, &m)
	return &m, code, err
}

// Order reads an order.
func (c *Client) Order(ctx context.Context, id uint64) (*ticket.Order, ticket.Code, error) {
	var o ticket.Order
	code, err := c.call(ctx, "GET", "/orders/"+strconv.FormatUint(id, 10), nil, &o)
	return &o, code, err
}

// Statuses asks every node about itself; a node that is down gives nil.
func (c *Client) Statuses(ctx context.Context) []*server.Status {
	all := make([]*server.Status, len(c.web))
	for i, host := range c.web {
		var s server.Status
		if code, _, err := c.try(ctx, "GET", host, "/status", nil, &s); code == ticket.OK && err == nil {
			all[i] = &s
		}
	}
	return all
}

// Buyer numbers one person's requests. It makes one at a time.
type Buyer struct {
	*Client
	Name string
	num  uint64
}

func (b *Buyer) write(ctx context.Context, path string, req server.Request) (r ticket.Reply, err error) {
	b.num++
	req.Buyer, req.Num = b.Name, b.num
	code, err := b.call(ctx, "POST", path, req, &r)
	r.Code = code
	return r, err
}

func (b *Buyer) Create(ctx context.Context, e ticket.EventSpec) (ticket.Reply, error) {
	return b.write(ctx, "/events", server.Request{CreateNew: &e})
}

func (b *Buyer) Hold(ctx context.Context, event string, seats []string, area string, qty int) (ticket.Reply, error) {
	return b.write(ctx, "/holds", server.Request{Event: event, Seats: seats, Area: area, Qty: qty})
}

func (b *Buyer) Release(ctx context.Context, order uint64) (ticket.Reply, error) {
	return b.write(ctx, fmt.Sprintf("/holds/%d/release", order), server.Request{})
}

func (b *Buyer) Checkout(ctx context.Context, order uint64) (ticket.Reply, error) {
	return b.write(ctx, fmt.Sprintf("/holds/%d/checkout", order), server.Request{})
}

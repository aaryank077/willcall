// Command rush sends a crowd of simulated buyers at a running cluster, then
// audits what was sold.
package main

import (
	"context"
	"flag"
	"log"
	"strings"
	"time"

	"github.com/aaryank077/willcall/internal/payment"
	"github.com/aaryank077/willcall/internal/rush"
)

func main() {
	web := flag.String("web", "127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003", "every node's address for buyers")
	pay := flag.String("payments", "http://127.0.0.1:9000", "payment service, for the audit")
	var s rush.Sale
	flag.StringVar(&s.Event, "event", "show", "name of the event to create; must be new")
	flag.IntVar(&s.Rows, "rows", 20, "rows of seats, at most 26")
	flag.IntVar(&s.PerRow, "per-row", 25, "seats per row")
	flag.IntVar(&s.Buyers, "buyers", 5000, "how many buyers")
	flag.DurationVar(&s.Arrive, "arrive", 5*time.Second, "buyers turn up over this long")
	flag.DurationVar(&s.Think, "think", 2*time.Second, "longest pause between a buyer's steps")
	flag.Parse()
	if s.Rows < 1 || s.Rows > 26 || s.PerRow < 1 || s.Buyers < 1 {
		log.Fatal("need 1-26 rows, and at least one seat per row and one buyer")
	}

	ctx := context.Background()
	c := rush.NewClient(strings.Split(*web, ","), 256)
	out, err := s.Run(ctx, c)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("sold out in %v: %d buyers arrived, %d holds, %d refused, %d declined, %d ran out before checkout; %d retries",
		out.Took.Round(time.Millisecond), out.Arrived, out.Holds, out.Refused, out.Declined, out.Lapsed, c.Retries.Load())
	rep, err := rush.Audit(ctx, c, payment.NewClient(*pay), s.Event, out.Purchases)
	log.Printf("audit: %v", rep)
	if err != nil {
		log.Fatalf("AUDIT FAILED:\n%v", err)
	}
}

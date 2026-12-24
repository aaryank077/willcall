// Command payments is a pretend payment service for local clusters.
package main

import (
	"flag"
	"log"
	"net/http"
	"time"

	"github.com/aaryank077/willcall/internal/payment"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:9000", "address to serve on")
	var s payment.Service
	flag.Float64Var(&s.DeclineRate, "decline", 0.1, "share of charges to decline")
	flag.DurationVar(&s.MinDelay, "min-delay", 20*time.Millisecond, "fastest answer")
	flag.DurationVar(&s.MaxDelay, "max-delay", 200*time.Millisecond, "slowest answer")
	flag.Parse()
	log.Fatal(http.ListenAndServe(*addr, s.Handler()))
}

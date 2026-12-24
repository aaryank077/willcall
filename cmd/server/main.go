// Command server runs one node of the ticket office.
package main

import (
	"flag"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/aaryank077/willcall/internal/server"
)

// addrs is a flag such as 1=host:port,2=host:port,3=host:port.
type addrs map[int]string

func (a addrs) String() string { return "" }

func (a addrs) Set(s string) error {
	for part := range strings.SplitSeq(s, ",") {
		id, addr, ok := strings.Cut(part, "=")
		n, err := strconv.Atoi(id)
		if !ok || err != nil || n < 1 || a[n] != "" {
			return fmt.Errorf("want 1=host:port,2=host:port,..., got %q", part)
		}
		a[n] = addr
	}
	return nil
}

func main() {
	peers, web := addrs{}, addrs{}
	var cfg server.Config
	flag.IntVar(&cfg.ID, "id", 0, "this node's number")
	flag.Var(peers, "peers", "every node's address for the other nodes: 1=host:port,2=host:port,...")
	flag.Var(web, "web", "every node's address for buyers, in the same form")
	flag.StringVar(&cfg.Dir, "dir", "", "data directory")
	flag.StringVar(&cfg.Payments, "payments", "http://127.0.0.1:9000", "payment service")
	flag.DurationVar(&cfg.Hold, "hold", 2*time.Minute, "how long a hold lasts")
	flag.IntVar(&cfg.SnapshotEvery, "snapshot-every", 10000, "log entries between snapshots; 0 for never")
	flag.BoolVar(&cfg.Group, "group", true, "let one fsync cover several entries")
	flag.Parse()
	cfg.Peers, cfg.Web = peers, web
	log.SetFlags(log.Ltime | log.Lmicroseconds)

	if peers[cfg.ID] == "" || web[cfg.ID] == "" || len(peers) != len(web) || cfg.Dir == "" || cfg.Hold < time.Millisecond {
		log.Fatal("need -id, -dir, and -peers and -web that both list every node")
	}
	log.Fatal(server.Run(cfg))
}

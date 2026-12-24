package cluster

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aaryank077/willcall/internal/rush"
)

// TestKillLeaders sells out a show on three real processes while the leader is
// killed over and over, then audits every seat, ticket and charge.
func TestKillLeaders(t *testing.T) {
	if testing.Short() {
		t.Skip("starts real processes")
	}
	dir := t.TempDir()
	if err := Build(dir); err != nil {
		t.Fatal(err)
	}
	c, err := Start(dir, Options{
		Nodes: 3, ServerArgs: []string{"-hold", "2s", "-snapshot-every", "200"},
		PaymentArgs: []string{"-min-delay", "200ms", "-max-delay", "600ms"}, // so that the sale outlasts several kills
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Stop()
	defer func() {
		for _, log := range logs(t, dir) {
			if strings.Contains(log, "DATA RACE") || strings.Contains(log, "panic:") {
				t.Errorf("a server failed:\n%s", log)
			}
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	killing, stopKilling := context.WithCancel(ctx)
	kills := make(chan int)
	go func() {
		n, err := c.KillLeaders(killing, time.Second, 300*time.Millisecond, func(id int, what string) { t.Logf("node %d %s", id, what) })
		if err != nil {
			t.Error(err)
		}
		kills <- n
	}()
	sale := rush.Sale{Event: "show", Rows: 8, PerRow: 25, Buyers: 1000, Arrive: 6 * time.Second, Think: time.Second}
	out, err := sale.Run(ctx, c.Client)
	stopKilling()
	n := <-kills
	if err != nil {
		t.Fatal(err)
	}
	if err := c.WaitLevel(15 * time.Second); err != nil {
		t.Error(err)
	}
	rep, err := rush.Audit(ctx, c.Client, c.Payments, "show", out.Purchases)
	t.Logf("%d leaders killed in %v: %v", n, out.Took.Round(time.Millisecond), rep)
	if err != nil {
		t.Error(err)
	}
	if rep.Sold != 200 || rep.SoldTwice != 0 || n < 2 {
		t.Errorf("want 200 seats sold once each, and at least 2 kills")
	}
}

func logs(t *testing.T, dir string) (all []string) {
	names, err := filepath.Glob(filepath.Join(dir, "*.log"))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		b, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, string(b))
	}
	return all
}

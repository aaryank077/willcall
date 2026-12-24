// Command drill starts a real cluster on this machine, puts it through
// something, and reports what it measured. Run it from the repository.
//
//	drill chaos      sell out a show while the leader is repeatedly killed
//	drill demo       the same, slower, with the page to watch on port 8001
//	drill bench      holds per second and latency
//	drill failover   from kill -9 of the leader to the next hold
//	drill restart    replaying the whole log against loading a snapshot
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/aaryank077/willcall/internal/cluster"
	"github.com/aaryank077/willcall/internal/rush"
	"github.com/aaryank077/willcall/ticket"
)

func main() {
	log.SetFlags(log.Ltime)
	drills := map[string]func([]string) error{
		"chaos": chaos, "demo": demo, "bench": bench, "failover": failover, "restart": restart,
	}
	if len(os.Args) < 2 || drills[os.Args[1]] == nil {
		log.Fatal("usage: drill chaos|demo|bench|failover|restart [flags]")
	}
	if err := drills[os.Args[1]](os.Args[2:]); err != nil {
		log.Fatal(err)
	}
}

// with runs fn on a fresh cluster in a temporary directory.
func with(o cluster.Options, fn func(*cluster.Cluster) error) error {
	dir, err := os.MkdirTemp("", "willcall-")
	if err != nil {
		return err
	}
	if err := cluster.Build(dir); err != nil {
		return err
	}
	c, err := cluster.Start(dir, o)
	if err == nil {
		err = fn(c)
		c.Stop()
	}
	if err != nil {
		return fmt.Errorf("%w (data and logs are in %s)", err, dir)
	}
	return os.RemoveAll(dir)
}

func chaos(args []string) error {
	fs := flag.NewFlagSet("chaos", flag.ExitOnError)
	nodes := fs.Int("nodes", 3, "cluster size")
	every := fs.Duration("every", 2*time.Second, "time between kills")
	fs.Parse(args)
	o := cluster.Options{Nodes: *nodes, Conns: 256, ServerArgs: []string{"-hold", "3s", "-snapshot-every", "1000"}}
	sale := rush.Sale{Event: "show", Rows: 20, PerRow: 25, Buyers: 5000, Arrive: 5 * time.Second, Think: 2 * time.Second}
	return with(o, func(c *cluster.Cluster) error { return rushAndKill(c, sale, 0, *every, 500*time.Millisecond) })
}

func demo(args []string) error {
	fs := flag.NewFlagSet("demo", flag.ExitOnError)
	wait := fs.Duration("wait", 5*time.Second, "time to open the page before the sale starts")
	linger := fs.Duration("linger", 10*time.Second, "time to look at the result")
	fs.Parse(args)
	o := cluster.Options{
		Nodes: 3, BasePort: 8001, Conns: 256,
		ServerArgs:  []string{"-hold", "5s"},
		PaymentArgs: []string{"-min-delay", "1s", "-max-delay", "4s", "-decline", "0.15"},
	}
	sale := rush.Sale{Event: "show", Rows: 20, PerRow: 25, Buyers: 5000, Arrive: 10 * time.Second, Think: 3 * time.Second}
	return with(o, func(c *cluster.Cluster) error {
		log.Printf("watch at http://%s/?event=show", c.Web[0])
		err := rushAndKill(c, sale, *wait, 4*time.Second, 1500*time.Millisecond)
		time.Sleep(*linger)
		return err
	})
}

func rushAndKill(c *cluster.Cluster, sale rush.Sale, wait, every, down time.Duration) error {
	time.Sleep(wait)
	log.Printf("%d buyers, %d seats", sale.Buyers, sale.Rows*sale.PerRow)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	killing, stop := context.WithCancel(ctx)
	var kills int
	var killErr error
	var wg sync.WaitGroup
	wg.Go(func() {
		kills, killErr = c.KillLeaders(killing, every, down, func(id int, what string) { log.Printf("node %d %s", id, what) })
	})
	out, err := sale.Run(ctx, c.Client)
	stop()
	wg.Wait()
	if err != nil {
		return err
	} else if killErr != nil {
		return killErr
	}
	log.Printf("sold out in %v with %d leaders killed: %d buyers arrived, %d holds, %d refused, %d payments declined, %d holds ran out before checkout; %d requests retried",
		out.Took.Round(time.Millisecond), kills, out.Arrived, out.Holds, out.Refused, out.Declined, out.Lapsed, c.Client.Retries.Load())
	if err := c.WaitLevel(20 * time.Second); err != nil {
		return err
	}
	rep, err := rush.Audit(ctx, c.Client, c.Payments, sale.Event, out.Purchases)
	log.Printf("audit: %v", rep)
	if err == nil && rep.Sold != rep.Seats {
		err = fmt.Errorf("only %d of %d seats sold", rep.Sold, rep.Seats)
	}
	return err
}

// openFloor creates an event that is one enormous standing area, so that holds
// never run out of places.
func openFloor(ctx context.Context, c *rush.Client) error {
	admin := &rush.Buyer{Client: c, Name: "admin"}
	r, err := admin.Create(ctx, ticket.EventSpec{Name: "field", Areas: []ticket.AreaSpec{{Name: "grass", Capacity: 100_000_000}}})
	if err == nil && r.Code != ticket.OK {
		err = fmt.Errorf("creating the event: %s", r.Code)
	}
	return err
}

func hold(ctx context.Context, b *rush.Buyer) (uint64, error) {
	r, err := b.Hold(ctx, "field", nil, "grass", 1)
	if err == nil && r.Code != ticket.OK {
		err = fmt.Errorf("hold: %s", r.Code)
	}
	return r.Order, err
}

func bench(args []string) error {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	clients := fs.Int("clients", 128, "requests in flight")
	length := fs.Duration("for", 8*time.Second, "how long to measure each setup")
	snapshot := fs.Int("snapshot-every", 10_000, "log entries between snapshots; 0 for never")
	fs.Parse(args)
	fmt.Println("| Nodes | Grouped fsync | Holds/s | p50 | p99 |")
	fmt.Println("|---|---|---|---|---|")
	for _, nodes := range []int{3, 5} {
		for _, group := range []bool{true, false} {
			o := cluster.Options{Nodes: nodes, Conns: *clients, ServerArgs: []string{
				fmt.Sprintf("-group=%v", group), "-snapshot-every", fmt.Sprint(*snapshot),
			}}
			err := with(o, func(c *cluster.Cluster) error {
				rate, lat, err := measure(c.Client, *clients, *length)
				if err == nil {
					fmt.Printf("| %d | %v | %.0f | %.1f ms | %.1f ms |\n", nodes, group, rate, millis(at(lat, 0.5)), millis(at(lat, 0.99)))
				}
				return err
			})
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func measure(c *rush.Client, clients int, length time.Duration) (float64, []time.Duration, error) {
	const warmUp = time.Second
	ctx, cancel := context.WithTimeout(context.Background(), length+warmUp+30*time.Second)
	defer cancel()
	if err := openFloor(ctx, c); err != nil {
		return 0, nil, err
	}
	from := time.Now().Add(warmUp)
	to := from.Add(length)
	var mu sync.Mutex
	var all []time.Duration
	var failed error
	var wg sync.WaitGroup
	for i := range clients {
		wg.Go(func() {
			b := &rush.Buyer{Client: c, Name: fmt.Sprint("bench ", i)}
			var mine []time.Duration
			var err error
			for err == nil {
				start := time.Now()
				_, err = hold(ctx, b)
				end := time.Now()
				if end.After(to) {
					break
				}
				if err == nil && end.After(from) {
					mine = append(mine, end.Sub(start))
				}
			}
			mu.Lock()
			defer mu.Unlock()
			all = append(all, mine...)
			if err != nil {
				failed = err
			}
		})
	}
	wg.Wait()
	slices.Sort(all)
	return float64(len(all)) / length.Seconds(), all, failed
}

func at(sorted []time.Duration, q float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[min(int(q*float64(len(sorted))), len(sorted)-1)]
}

func millis(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func failover(args []string) error {
	fs := flag.NewFlagSet("failover", flag.ExitOnError)
	kills := fs.Int("kills", 100, "how many leaders to kill")
	nodes := fs.Int("nodes", 3, "cluster size")
	fs.Parse(args)
	return with(cluster.Options{Nodes: *nodes}, func(c *cluster.Cluster) error {
		ctx := context.Background()
		if err := openFloor(ctx, c.Client); err != nil {
			return err
		}
		b := &rush.Buyer{Client: c.Client, Name: "prober"}
		var times []time.Duration
		for range *kills {
			if _, err := hold(ctx, b); err != nil {
				return err
			}
			id, err := c.WaitLeader(10 * time.Second)
			if err != nil {
				return err
			}
			start := time.Now()
			if err := c.Kill(id); err != nil {
				return err
			}
			if _, err := hold(ctx, b); err != nil {
				return err
			}
			times = append(times, time.Since(start))
			if err := c.StartNode(id); err != nil {
				return err
			}
			if err := c.WaitLevel(10 * time.Second); err != nil {
				return err
			}
		}
		slices.Sort(times)
		fmt.Printf("%d nodes, %d kills: p50 %.0f ms, p90 %.0f ms, p99 %.0f ms, longest %.0f ms\n", *nodes, len(times),
			millis(at(times, 0.5)), millis(at(times, 0.9)), millis(at(times, 0.99)), millis(times[len(times)-1]))
		return nil
	})
}

func restart(args []string) error {
	fs := flag.NewFlagSet("restart", flag.ExitOnError)
	entries := fs.Int("entries", 100_000, "commands to run before restarting")
	fs.Parse(args)
	for _, every := range []int{0, 10_000} {
		o := cluster.Options{Nodes: 3, Conns: 256, ServerArgs: []string{"-snapshot-every", fmt.Sprint(every)}}
		err := with(o, func(c *cluster.Cluster) error {
			ctx := context.Background()
			if err := openFloor(ctx, c.Client); err != nil {
				return err
			}
			// Hold and release, so that the log is long and the state is small.
			const workers = 256
			errs := make(chan error, workers)
			for i := range workers {
				go func() {
					b := &rush.Buyer{Client: c.Client, Name: fmt.Sprint("worker ", i)}
					for range *entries / workers / 2 {
						id, err := hold(ctx, b)
						if err == nil {
							_, err = b.Release(ctx, id)
						}
						if err != nil {
							errs <- err
							return
						}
					}
					errs <- nil
				}()
			}
			for range workers {
				if err := <-errs; err != nil {
					return err
				}
			}
			var times []time.Duration
			var target uint64
			for range 5 {
				if err := c.WaitLevel(20 * time.Second); err != nil {
					return err
				}
				id := c.Leader()%3 + 1 // a follower
				target = c.Client.Statuses(ctx)[id-1].Applied
				if err := c.Kill(id); err != nil {
					return err
				}
				start := time.Now()
				if err := c.StartNode(id); err != nil {
					return err
				}
				for {
					if s := c.Client.Statuses(ctx)[id-1]; s != nil && s.Applied >= target {
						break
					}
					time.Sleep(time.Millisecond)
				}
				times = append(times, time.Since(start))
			}
			slices.Sort(times)
			how := "whole log"
			if every > 0 {
				how = fmt.Sprintf("snapshot every %d entries", every)
			}
			fmt.Printf("%s, %d entries: median %.0f ms, range %.0f-%.0f ms\n", how, target, millis(times[2]), millis(times[0]), millis(times[4]))
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

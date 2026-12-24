// Package cluster runs a real cluster of server processes on this machine, for
// tests, measurements and the demo.
package cluster

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/aaryank077/willcall/internal/payment"
	"github.com/aaryank077/willcall/internal/rush"
	"github.com/aaryank077/willcall/internal/server"
)

// Cluster is a set of node processes and one payment service.
type Cluster struct {
	Dir      string // binaries, data and logs
	Web      []string
	Client   *rush.Client
	Payments *payment.Client

	args     []string // for every server
	procs    []*exec.Cmd
	payments *exec.Cmd
}

// Options for Start. The zero value gives default settings.
type Options struct {
	Nodes       int
	BasePort    int      // pages are served from here on; 0 picks free ports
	ServerArgs  []string // extra server flags
	PaymentArgs []string // extra payment service flags
	Conns       int      // the client's connections per node
}

// Build compiles the two binaries into dir. It must run inside the module.
func Build(dir string) error {
	for _, name := range []string{"server", "payments"} {
		args := append([]string{"build", "-o", filepath.Join(dir, name)}, buildFlags...)
		cmd := exec.Command("go", append(args, "github.com/aaryank077/willcall/cmd/"+name)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("building %s: %w\n%s", name, err, out)
		}
	}
	return nil
}

// Start launches everything in dir, which must already hold the binaries.
func Start(dir string, o Options) (*Cluster, error) {
	ports, err := pickPorts(2*o.Nodes+1, o.BasePort)
	if err != nil {
		return nil, err
	}
	c := &Cluster{Dir: dir, procs: make([]*exec.Cmd, o.Nodes)}
	var peers, web []string
	for i := range o.Nodes {
		c.Web = append(c.Web, ports[i])
		web = append(web, fmt.Sprintf("%d=%s", i+1, ports[i]))
		peers = append(peers, fmt.Sprintf("%d=%s", i+1, ports[o.Nodes+i]))
	}
	pay := ports[2*o.Nodes]
	c.Client = rush.NewClient(c.Web, max(o.Conns, 64))
	c.Payments = payment.NewClient("http://" + pay)
	c.args = append([]string{
		"-peers", strings.Join(peers, ","), "-web", strings.Join(web, ","), "-payments", "http://" + pay,
	}, o.ServerArgs...)

	if c.payments, err = c.launch("payments", "payments.log", append([]string{"-addr", pay}, o.PaymentArgs...)...); err != nil {
		return nil, err
	}
	for id := 1; id <= o.Nodes; id++ {
		if err := c.StartNode(id); err != nil {
			c.Stop()
			return nil, err
		}
	}
	if _, err := c.WaitLeader(10 * time.Second); err != nil {
		c.Stop()
		return nil, err
	}
	return c, nil
}

// pickPorts returns n free local addresses.
func pickPorts(n, base int) (addrs []string, err error) {
	for i := range n {
		port := 0
		if base != 0 {
			port = base + i
		}
		ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
		if err != nil {
			return nil, err
		}
		defer ln.Close()
		addrs = append(addrs, ln.Addr().String())
	}
	return addrs, nil
}

func (c *Cluster) launch(name, logName string, args ...string) (*exec.Cmd, error) {
	f, err := os.OpenFile(filepath.Join(c.Dir, logName), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	cmd := exec.Command(filepath.Join(c.Dir, name), args...)
	cmd.Stdout, cmd.Stderr = f, f
	return cmd, cmd.Start()
}

// StartNode starts a node that is not running, on its old data.
func (c *Cluster) StartNode(id int) error {
	args := append([]string{"-id", fmt.Sprint(id), "-dir", filepath.Join(c.Dir, fmt.Sprintf("node%d", id))}, c.args...)
	cmd, err := c.launch("server", fmt.Sprintf("node%d.log", id), args...)
	if err == nil {
		c.procs[id-1] = cmd
	}
	return err
}

// Kill ends a node with SIGKILL, as kill -9 does.
func (c *Cluster) Kill(id int) error {
	cmd := c.procs[id-1]
	c.procs[id-1] = nil
	if err := cmd.Process.Kill(); err != nil {
		return fmt.Errorf("node %d had already stopped (see its log): %w", id, err)
	}
	cmd.Wait()
	return nil
}

// Leader returns the node that leads in the newest term, or 0.
func (c *Cluster) Leader() int {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	id, term := 0, uint64(0)
	for _, s := range c.Client.Statuses(ctx) {
		if s != nil && s.Role == "leader" && s.Term > term {
			id, term = s.ID, s.Term
		}
	}
	return id
}

// WaitLeader waits for a leader.
func (c *Cluster) WaitLeader(limit time.Duration) (int, error) {
	for end := time.Now().Add(limit); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if id := c.Leader(); id != 0 {
			return id, nil
		}
	}
	return 0, errors.New("no leader")
}

// WaitLevel waits until every node has applied the whole log.
func (c *Cluster) WaitLevel(limit time.Duration) error {
	var last []*server.Status
	for end := time.Now().Add(limit); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		last = c.Client.Statuses(ctx)
		cancel()
		level := true
		for _, s := range last {
			if s == nil || last[0] == nil || s.Leader == 0 || s.Term != last[0].Term || s.Last != last[0].Last || s.Applied != s.Last {
				level = false
			}
		}
		if level {
			return nil
		}
	}
	return fmt.Errorf("nodes did not level out: %+v", last)
}

// KillLeaders kills the leader and restarts it a moment later, over and over
// until ctx ends. It returns how many it killed, with every node running.
func (c *Cluster) KillLeaders(ctx context.Context, every, down time.Duration, note func(id int, what string)) (int, error) {
	kills := 0
	for {
		select {
		case <-ctx.Done():
			return kills, nil
		case <-time.After(every):
		}
		id, err := c.WaitLeader(10 * time.Second)
		if err != nil {
			return kills, err
		}
		if err := c.Kill(id); err != nil {
			return kills, err
		}
		kills++
		note(id, "killed")
		time.Sleep(down)
		if err := c.StartNode(id); err != nil {
			return kills, err
		}
		note(id, "restarted")
	}
}

// Stop kills every process this cluster started.
func (c *Cluster) Stop() {
	for _, cmd := range append(c.procs, c.payments) {
		if cmd != nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
	}
}

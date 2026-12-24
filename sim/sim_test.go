package sim

import (
	"flag"
	"os"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

var (
	seeds    = flag.Int("seeds", 1000, "how many seeds TestSeeds runs")
	from     = flag.Uint64("from", 1, "first seed")
	replay   = flag.Uint64("replay", 0, "replay this one seed in TestReplay, printing every event")
	bugFlag  = flag.Int("bug", 0, "planted bug for TestReplay, 1-10")
	bugSeeds = flag.Int("bugseeds", 20000, "most seeds TestPlantedBugs tries per bug")
)

// checkTimeout is how long Porcupine gets for one event's history.
const checkTimeout = 10 * time.Second

// forSeeds calls fn for n seeds, spread over the CPUs, until fn returns false.
func forSeeds(n int, fn func(seed uint64) bool) {
	var next atomic.Uint64
	var stop atomic.Bool
	var wg sync.WaitGroup
	for range runtime.GOMAXPROCS(0) {
		wg.Go(func() {
			for !stop.Load() {
				i := next.Add(1) - 1
				if i >= uint64(n) {
					return
				}
				if !fn(*from + i) {
					stop.Store(true)
				}
			}
		})
	}
	wg.Wait()
}

func TestSeeds(t *testing.T) {
	var mu sync.Mutex
	var total Stats
	ran, unproven, ops, failures := 0, 0, 0, 0
	forSeeds(*seeds, func(seed uint64) bool {
		r := Run(Config{Seed: seed})
		verdict := porcupine.Ok
		if r.Violation == nil {
			verdict = linearizable(r, checkTimeout)
		}
		mu.Lock()
		defer mu.Unlock()
		ran++
		ops += len(r.History)
		addStats(&total, r.Stats)
		if verdict == porcupine.Unknown {
			unproven++
		}
		if r.Violation != nil {
			t.Errorf("seed %d: %v", seed, r.Violation)
			failures++
		} else if verdict == porcupine.Illegal {
			t.Errorf("seed %d: the history is not linearizable", seed)
			failures++
		}
		return failures < 5
	})
	t.Logf("%d runs, %d failures; %d histories not proven either way; %d operations", ran, failures, unproven, ops)
	t.Logf("totals: %+v", total)
}

func addStats(to *Stats, s Stats) {
	a, b := reflect.ValueOf(to).Elem(), reflect.ValueOf(s)
	for i := range a.NumField() {
		a.Field(i).SetInt(a.Field(i).Int() + b.Field(i).Int())
	}
}

// TestPlantedBugs switches on one mistake at a time and counts the seeds until
// a check notices.
func TestPlantedBugs(t *testing.T) {
	for bug := NoBug + 1; bug <= NumBugs; bug++ {
		t.Run(bug.String(), func(t *testing.T) {
			var mu sync.Mutex
			first, why := uint64(0), ""
			forSeeds(*bugSeeds, func(seed uint64) bool {
				r := Run(Config{Seed: seed, Bug: bug})
				found := ""
				if r.Violation != nil {
					found = r.Violation.Error()
				} else if linearizable(r, checkTimeout) == porcupine.Illegal {
					found = "the history is not linearizable"
				}
				if found == "" {
					return true
				}
				mu.Lock()
				defer mu.Unlock()
				if first == 0 || seed < first {
					first, why = seed, found
				}
				return false
			})
			if first == 0 {
				t.Fatalf("not caught in %d runs", *bugSeeds)
			}
			why, _, _ = strings.Cut(why, "\n")
			t.Logf("caught on run %d: %s", first-*from+1, why)
		})
	}
}

// TestSameSeedSameRun guards against hidden randomness, such as map order.
func TestSameSeedSameRun(t *testing.T) {
	for seed := uint64(1); seed <= 50; seed++ {
		a, b := Run(Config{Seed: seed}), Run(Config{Seed: seed})
		if a.Hash != b.Hash || !reflect.DeepEqual(a.History, b.History) {
			t.Fatalf("seed %d gave two different runs", seed)
		}
	}
}

// TestReplay prints everything that happens in one run:
//
//	go test ./sim -run TestReplay -v -replay 1234
func TestReplay(t *testing.T) {
	if *replay == 0 {
		t.Skip("no -replay seed given")
	}
	r := Run(Config{Seed: *replay, Bug: Bug(*bugFlag), Trace: os.Stdout})
	t.Logf("%+v", r.Stats)
	if r.Violation != nil {
		t.Fatal(r.Violation)
	}
	if v := linearizable(r, checkTimeout); v != porcupine.Ok {
		t.Fatalf("linearizability check: %v", v)
	}
}

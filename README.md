# willcall

A ticket office for live venues that runs on 3 or 5 machines, keeps them in agreement with a from-scratch Raft, and does not sell the same seat twice when servers crash in the middle of an on-sale rush. Written in Go with the standard library only, plus [Porcupine](https://github.com/anishathalye/porcupine) in tests.

![5,000 buyers rush a 500-seat show while the leading node is killed four times](docs/demo.gif)

*5,000 simulated buyers, 500 seats, three real processes. The leader is killed with `kill -9` four times. 500 sold, 0 sold twice, and every order charged exactly once.*

## Results

| | |
|---|---|
| Simulated runs with crashes, partitions and message loss | 10,000, with 0 failures |
| Client histories that are linearizable | all 10,000; none timed out |
| Planted bugs caught | 8 of 8 |
| Failover, from `kill -9` of the leader to the next successful hold, 100 kills | p50 213 ms, p99 311 ms |
| Restart with 99,842 log entries | 196 ms replaying the log, 49 ms from a snapshot |

Those 10,000 runs cover 20 hours of cluster time and take 21 seconds. They include 68,146 crashes (20,877 in the middle of a disk operation, 6,623 leaving a torn write), 71,542 partitions and 1.7 million lost messages.

Throughput with 128 requests in flight:

| Nodes | Entries per fsync | Holds/s | p50 | p99 |
|---|---|---|---|---|
| 3 | grouped | 19,820 | 4.9 ms | 49.9 ms |
| 3 | one | 2,241 | 56.3 ms | 74.1 ms |
| 5 | grouped | 17,236 | 6.0 ms | 56.7 ms |
| 5 | one | 1,945 | 65.2 ms | 82.7 ms |

**Read these with care.** Every node, the load generator and the payment service shared one cloud VM (4 vCPUs of a 2.1 GHz Xeon, 15 GB of memory). That hides network delay, and makes the nodes compete for the same CPUs. An fsync there takes about 0.1 ms (p99 1.1 ms), which is faster than many real disks.

## Try it

Needs Go 1.27.

```sh
go test ./...                                    # everything, including a real cluster under kill -9
go test ./sim -run TestSeeds -seeds 10000 -v     # the 10,000 runs
go test ./sim -run TestPlantedBugs -v            # each bug, and how it was caught
go test ./sim -run TestReplay -v -replay 1234    # replay one seed, printing every event

go run ./cmd/drill demo                          # then open http://127.0.0.1:8001/?event=show
go run ./cmd/drill chaos                         # rush while the leader is killed every 2 s
go run ./cmd/drill bench                         # the tables above
go run ./cmd/drill failover
go run ./cmd/drill restart
```

Or start a cluster by hand:

```sh
go build -o bin/ ./cmd/...
bin/payments &
for i in 1 2 3; do
  bin/server -id $i -dir data/$i -hold 5s \
    -peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 \
    -web   1=127.0.0.1:8001,2=127.0.0.1:8002,3=127.0.0.1:8003 &
done
bin/rush          # 5,000 buyers, then an audit
```

Holds last 2 minutes by default. The rush wants shorter ones, because some of its buyers wander off and leave their seats held.

## How it works

```
buyers ─► HTTP server ─► raft ─► committed log ─► ticket office ─► reply
                         ▲  │                    (seats, holds, orders)
                messages │  │ entries to save, messages to send
                         │  ▼
     real cluster:  TCP + disk + system clock
     simulator:     fake network + fake disk + fake clock, all from one seed
```

| Package | Job |
|---|---|
| `raft/` | Elections, replication, snapshots, safe reads. Takes a message or a tick; returns what to save, send and apply |
| `ticket/` | Seats, holds, orders, expiry. Takes a committed command; returns a result |
| `storage/` | Write-ahead log with checksums, and atomic snapshots |
| `node/` | Joins those three into one replica, still without a clock, network or goroutine |
| `sim/` | Fake network, disk and clock; fault injection; the checks |
| `internal/` | The real server, client, payment service and process killer |
| `cmd/` | `server`, `payments`, `rush` and `drill` |

The simulator replaces only the outermost layer. The real storage code runs in it, on a fake disk that forgets what was not synced, and so does the real message encoding.

**Saving.** A node's term, vote and log entries are on disk before it sends anything that depends on them. Requests that arrive during one fsync share the next one. A torn last record is cut off on restart. Damage *before* intact records is not a crash but lost data, so the node refuses to start.

**Time.** No node ends a hold by its own clock. The leader stamps each command, and every node works from the stamps in the log. Ticket time is the largest stamp so far.

**Retries.** Each request carries a buyer id and a request number. The office keeps each buyer's last number and answer, in snapshots too, so a retried hold gets the first answer and takes no more seats. A buyer makes one request at a time.

**Payment.** The leader asks for payment only once the checkout is committed, with the order id as the idempotency key. A new leader finds the orders still marked paying and asks again with the same key.

**Reads.** Before answering a read, a leader commits a blank entry in its own term, then hears from a majority that it still leads.

## HTTP

Writes carry `buyer` and `num`. To retry, send the same pair again, to any node. A node that does not lead answers 503 and says who does.

| Request | Body |
|---|---|
| `POST /events` | `{"buyer","num","create_new":{"name","price","seats":["A1"],"areas":[{"name","capacity"}]}}` |
| `POST /holds` | `{"buyer","num","event","seats":["A1"],"area","qty"}`, for 1–8 places, all or none |
| `POST /holds/{id}/release`, `/checkout` | `{"buyer","num"}` |
| `GET /events/{name}`, `/orders/{id}`, `/status` | |

## Testing

One seed decides every delay, crash and purchase. Runs include lost, late, duplicated and reordered messages; two-way and one-way partitions; crashes that lose unsaved writes or tear the last one; clocks that disagree and drift; disk stalls; and slow or lost payment replies.

Checked in every run:

- Raft's five safety properties: one leader per term, leaders only append, matching logs, complete leaders, identical applied entries.
- Each place has at most one owner, and general admission stays within capacity.
- Every ticket a buyer was told they own is still theirs at the end.
- Once faults stop, a leader emerges, and every order ends sold with one charge or released with none.
- All nodes end with identical ticket state.
- Porcupine finds each event's history linearizable, against a separate, simpler model of the office. Requests that never got an answer may take effect at any later time, or never. A check that times out counts as not proven.

### Planted bugs

| | Bug | Caught on run | By |
|---|---|---|---|
| 1 | Reply to a vote before saving it | 43 | two leaders in one term |
| 2 | Commit an older term's entry by counting copies | 2,068 | a leader missing a committed entry |
| 3 | Delete log entries on a late, duplicated message | 1 | the cluster never settles |
| 4 | Serve reads without confirming leadership | 5 | Porcupine |
| 5 | Forget the request numbers when taking a snapshot | 4 | nodes answer a retry differently |
| 6 | Expire holds from each node's own clock | 1 | nodes disagree on a hold |
| 7 | Take some of the seats when a multi-seat hold fails | 1 | a held seat with no order |
| 8 | Use a new payment key after failover | 1 | a charge for a declined order |

Bug 2 is Figure 8 of the Raft paper. Random crashes did not produce it in 4,000 runs, so some runs now hunt each new leader: they cut it off from part of the cluster as it is elected, then crash it.

### Bugs it found that nobody planted

- **A log that could not be reopened.** If a node crashed after saving a snapshot but before rewriting its log, it carried on appending to the old log and left a gap. The next restart failed. The leader hunt exposed this, in 2 of 2,000 seeds. `TestCrashBetweenSnapshotAndLog` now covers it.
- **A message storm.** While chasing bug 3: a leader and a follower that had lost acknowledged entries traded rejections as fast as the network allowed. The leader now waits for the next heartbeat.

Benchmarking turned up one more: JSON snapshots of 100,000 orders paused a node for 180 ms, longer than the shortest election timeout. The binary format takes 23 ms.

## Limits

- Passing runs build confidence. They do not prove correctness.
- One leader does all the writes, so adding nodes adds safety, not speed. Splitting events across clusters would be the next step.
- A new leader with a fast clock can end a hold early.
- A node stops to take a snapshot, and the pause grows with the number of orders. It is most of the p99 above.
- A snapshot is sent as one message, so a very large one delays the messages behind it.
- Each buyer's last answer is kept forever.
- Nodes cannot be added or removed while running. There are no user accounts, no encryption and no real payments: anyone who can reach the ports can read any order.

## References

- [In Search of an Understandable Consensus Algorithm (extended version)](https://raft.github.io/raft.pdf), Diego Ongaro and John Ousterhout
- [Porcupine](https://github.com/anishathalye/porcupine), Anish Athalye

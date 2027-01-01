# Measuring a relay connection

On Linux, from a clean Git checkout with the pre-rewrite commit
`068934cf8b99fb3d0b023501119aec0359e773e1` available, run

```sh
bash apps/chat/relay-server/compare.sh
```

Allow room for two release builds in the temporary directory, access to
the child process's `/proc` memory statistics and more than 400 tasks.
The earlier server uses two threads per connection in addition to its
runtime. A failed handshake under a task limit invalidates the trial.

The script builds both committed trees with their locked dependencies.
It runs the same WebSocket client from the newer revision against each
binary three times, alternating which server goes first. Compare complete
runs on the same machine. Each `COST` line describes a fresh server process.
Keep the timing measurements out of pass/fail criteria.

## Workload

- Connect one or 200 real loopback WebSockets, each in its own room.
  Every peer sends reliable frames to itself. This measures a complete
  trip through routing and writing with exactly one connection per client.
  It does not measure traffic between peers or maximum pipelined throughput.
- Use 128-byte bodies and lane capacities of 64 reliable, 16 display and
  32 bulk frames. Wait for all bindings. Warm up with ten frames per client.
- Keep one frame outstanding per client. Time 2,000 frames for one client
  or 100 each for 200 concurrent clients. Throughput includes preparation
  and validation. Latency runs from the start of the WebSocket send through
  receipt and decoding, with nearest-rank percentiles across all frames.
- Compare every envelope including its sequence and payload. Check the
  forwarding, queue and write totals including warm-up. Drop the sockets
  and wait for zero bindings. Report elapsed teardown time at the stats
  polling resolution of 10 ms. The deadlines catch hangs.

## Memory

Measure server RSS in KiB from `smaps_rollup`, excluding the separate client
process. Subtract idle RSS before any clients connect. Sample after binding,
after warm-up, after measured traffic drains, when all bindings disappear
and one second later. Check the counters again after that last interval.
RSS includes allocator retention. These snapshots cannot establish a leak
or separate runtime allocations from socket or application buffers.
The high-water mark counts queued frames per connection. It gives context
for backlog and cannot be converted into process memory.

## Results, 1 January 2027

[The comparison job](https://github.com/intendednull/funga/actions/runs/53132843426/job/164533025877)
used a single Ubuntu 24.04 runner with four logical CPUs and Rust 1.98.1.
Earlier is `068934c`. Current is the Armillaria server in `132fa1d`.
The CI checkout `658d8fd` had the same Git tree as `132fa1d`. All twelve
trials completed with exact counts. A separate local attempt at 200 clients
hit a 400-task limit during the earlier server's handshake and is excluded.

With 200 clients, median throughput rose from 3,075 to 10,675 frames/s.
The median of the three p99 latencies fell from 636.85 to 20.79 ms.
With one client, throughput fell from 8,997 to 4,354 frames/s and median
latency rose from 110 to 224 µs. The results apply to this workload.

### Traffic and teardown

Rows follow execution order. Latencies are in microseconds and closing
time is in milliseconds. A first stats reply can already show zero bindings.

| Server | Clients | Frames/s | p50 µs | p99 µs | Close ms |
|---|---:|---:|---:|---:|---:|
| Earlier | 1 | 8997 | 107.0 | 142.4 | 0.16 |
| Earlier | 200 | 3055 | 45615.1 | 597685.4 | 17.46 |
| Current | 1 | 4230 | 232.0 | 287.8 | 10.37 |
| Current | 200 | 10776 | 18497.3 | 20355.3 | 35.98 |
| Current | 1 | 4354 | 223.4 | 284.7 | 10.37 |
| Current | 200 | 10675 | 18458.0 | 22735.6 | 41.51 |
| Earlier | 1 | 8679 | 111.2 | 142.1 | 10.26 |
| Earlier | 200 | 3558 | 45462.8 | 636845.2 | 20.06 |
| Earlier | 1 | 9035 | 110.3 | 143.6 | 0.16 |
| Earlier | 200 | 3075 | 45720.3 | 719870.7 | 19.81 |
| Current | 1 | 4400 | 223.6 | 274.9 | 10.34 |
| Current | 200 | 10513 | 18967.1 | 20785.3 | 26.17 |

### Server memory

All values are KiB. Idle is absolute RSS. The other columns are changes
from that trial's idle RSS. Drained is after measured traffic with sockets
still open. Closed is the first observed zero binding count.

| Server | Clients | Idle | Bound | Warm | Drained | Closed | 1 s later |
|---|---:|---:|---:|---:|---:|---:|---:|
| Earlier | 1 | 4484 | 156 | 164 | 288 | 416 | 416 |
| Earlier | 200 | 4464 | 7740 | 8788 | 9020 | 7972 | 4660 |
| Current | 1 | 8072 | 612 | 780 | 3844 | 3692 | 3692 |
| Current | 200 | 8128 | 44756 | 48616 | 66684 | 60264 | 60264 |
| Current | 1 | 8048 | 644 | 824 | 3908 | 3744 | 3744 |
| Current | 200 | 8108 | 44688 | 48580 | 66756 | 60408 | 60408 |
| Earlier | 1 | 4468 | 100 | 116 | 300 | 428 | 428 |
| Earlier | 200 | 4476 | 7736 | 8712 | 8904 | 5436 | 4484 |
| Earlier | 1 | 4476 | 100 | 112 | 296 | 424 | 424 |
| Earlier | 200 | 4464 | 7768 | 8816 | 9064 | 5696 | 4616 |
| Current | 1 | 7932 | 852 | 920 | 3976 | 3816 | 3816 |
| Current | 200 | 8112 | 44704 | 48648 | 66800 | 60480 | 60480 |

With 200 clients, median RSS above idle after traffic grew from 9,020
to 66,756 KiB, about 45 versus 334 KiB per connected client including
shared costs. One second after disconnect, the medians were 4,616 and
60,408 KiB above idle. Both servers had ten threads at idle and again
one second after closing. While connected, the earlier server used 12
threads for one client and 410 for 200. The current server stayed at ten.

The queue high-water mark was one frame for every trial. The workload
allows at most 25 KiB of distinct payload in flight with 200 clients.
That excludes framing, copies and reserved capacity. Neither server's
stats report allocator ownership. Separating retained transport buffers
from runtime state would require allocation tracing.

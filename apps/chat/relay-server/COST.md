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

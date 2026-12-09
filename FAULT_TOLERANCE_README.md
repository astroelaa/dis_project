# Fault Tolerance Notes

This file explains how the coordinator recovers work when a worker disconnects. The overall launch guide is in [README.md](README.md).

## Worker status and heartbeat

Each worker sends a heartbeat every second while it is connected. It reports its core count, current hashes per second, active chunk ID, and candidates checked in that chunk. The coordinator marks a worker `SUSPECTED` after 3 seconds without a heartbeat and `FAILED` after 6 seconds.

A worker that loses its connection is detected immediately by the coordinator's socket reader. The timeout covers a worker that leaves its TCP connection open but stops sending heartbeats.

## Reassigning unfinished work

The coordinator stores each chunk's range, owner, completion state, and generation number. When a worker fails, `ChunkRecoveryManager` clears the owner of its unfinished chunks. The next `READY` request can receive that same range again.

Every reassignment increments the generation number. A result is accepted only if its chunk ID, generation, and worker ID still match the current assignment. This prevents an old worker result from completing a newer assignment.

## Global cancellation

When a worker reports a candidate, the coordinator verifies the SHA-256 hash before accepting it. It then broadcasts `ABORT` to all connected workers. Each worker has a dedicated socket-reader thread that sets a shared `volatile` cancellation flag. Search threads check that flag every 256 candidate indexes and then leave their ranges.

When every chunk completes without a match, the coordinator broadcasts `NOTFOUND` so workers exit cleanly.

## How to reproduce recovery locally

This is a local protocol check only. Use one coordinator and separate worker processes on the same PC; it does not count as the required physical-device demo.

1. Start the coordinator using a large search space, such as length 7, with an all-zero hash.
2. Start a worker and force-stop its process while it is searching.
3. Start a replacement worker with the same hash, charset, and length.
4. In the coordinator output, confirm the unfinished chunk is recovered and then assigned with generation 2.

To check the heartbeat timeout, start the first worker with `-Dworker.disableHeartbeat=true` before `-cp`. Leave its socket open. After the failure timeout, check that the coordinator recovers the active chunk and the replacement receives the incremented generation.

## Local verification recorded

On 2026-12-09, the current source compiled and the standard lower-bound, medium, upper-bound, and exhaustion vectors passed in local runs. Two local worker processes found the medium vector and both exited after cancellation. A forced process disconnect and a silent-heartbeat timeout each recovered a chunk; in both checks, a replacement received the same chunk with generation 2. The dashboard API returned live worker throughput and progress.

These checks ran on one PC. The required speedup measurements, under-one-second cancellation timing on the team's hardware, and physical multi-device failure demo still need to be performed with the team's real devices.

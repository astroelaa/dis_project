# Assignment requirement review

Reviewed against the Alexandria University Distributed Systems brief on 2026-12-13. This review distinguishes software behavior checked locally from evidence that must come from the team's physical devices.

## Requirements and current status

| Requirement | Code status | Evidence still needed |
|---|---|---|
| Coordinator owns the keyspace and distributes ranges to workers | Implemented. It splits the numeric keyspace into half-open ranges and assigns work as workers request it. | Live demo on the team's LAN. |
| Dynamic worker registration | Implemented. The coordinator accepts worker connections while the search is running and checks that each worker's hash, alphabet, and length match. | Demonstrate adding a physical worker during a running search. |
| Local parallel hashing with a private SHA-256 instance per thread | Implemented with an `ExecutorService`; each search thread creates its own `MessageDigest` and checks the shared cancellation state. | Repeat or capture the one-machine thread-count benchmark on the team's selected laptop for the report. A prior local check measured 29.972 s with one thread and 9.279 s with eight threads (3.23x); this is not the physical-cluster comparison. |
| Worker loss and exact range recovery | Implemented. Disconnect, heartbeat timeout, or a 15-second active-chunk progress lease timeout returns active ranges to the queue; reassignment increments the generation. Stale `NOTFOUND` results are rejected; a hash-verified `FOUND` remains valid even if its lease is stale. | Instructor-visible physical crash/disconnect demo. Local no-progress test kept heartbeats alive, expired the 3-second test lease, and reassigned the exact chunk as generation 2. This is not physical-cluster evidence. |
| Global cancellation within one second | Implemented. A verified match causes an `ABORT` broadcast; workers poll cancellation while hashing and acknowledge the stop. The coordinator waits up to 900 ms for acknowledgements before closing sockets. | Measure on all physical workers during the team demo. Latest local two-worker vector recorded both acknowledgements at 2 ms and 15 ms coordinator-measured. This is not physical-cluster evidence. |
| Four standard length-5 vectors | Passed locally after the coordinator refactor: `aaaaa`, `z9x2a`, `99999`, and zero-hash exhaustion. | Re-run/capture on the team setup for the live evaluation if required. |
| Length-6 cluster stress test | L=6 code path passed locally with target `aaaaaa`. | Still needs the instructor's live target hash on the physical cluster, including the requested failure case. |
| Bonus A dashboard | Implemented: worker ID/address/environment, health, threads, per-worker and aggregate throughput, progress, assignments, and events. | Capture real-device screenshots; manually entered model/RAM/core details and screenshots are not independently verified by software. |
| Bonus B mobile worker and adaptive sizing | Java worker can run in Android Termux. Chunk sizes adapt to reported worker throughput (1,000 minimum, 500,000 maximum, about two seconds target). The coordinator retains the last active throughput for sizing separately from live throughput, so an idle 0 H/s heartbeat does not erase the sizing estimate. A local TCP protocol regression sent 200,000 H/s followed by an idle heartbeat and confirmed the next assignment remained 400,000 candidates. | Test the actual phone over Wi-Fi and capture its observed sizes/throughput. This protocol check is not a phone benchmark. The 1,000 minimum may exceed the two-second target on an exceptionally slow phone. iOS and browser WebWorker clients are not included. |
| Report evidence export | ZIP includes recorded runs, samples, raw events, entered device specifications, calculated speedup tables, `speedup-chart.svg`, chunk-size summaries, adaptive assignment-size summaries, and protocol explanations. | Run each physical configuration first; export once at the end. Place screenshots separately and assemble/review the concise two-page report. |

## Physical performance tests still needed

For the user's team setup, keep the same coordinator PC and compare one worker laptop, both worker laptops, and both laptops plus the phone. Use the same exhausted search configuration each time and label completed runs `1 device`, `2 devices`, and `3 devices`. The coordinator is not currently a hashing worker, so list it separately in the hardware table and confirm with the instructor whether their device count includes the coordinator.

For chunk-size analysis, use the same physical worker set and exhausted search at fixed sizes (set `search.chunk.min` and `search.chunk.max` to the same value for each run). The ZIP summarizes elapsed time and assignment counts; the report should discuss the measured balance between assignment/network overhead and waiting for slower devices.

Recovery and cancellation must be demonstrated on physical devices for grading. Local process tests confirm the code paths but do not establish real Wi-Fi failure detection or the one-second deadline on the team's hardware.

## Instructor clarification

The brief's literal alphabet `abcdefgijklmnopqrstuvwxyz0123456789` omits `h` and contains 35 characters, despite stating `N = 36`. The current project default is `abcdefghijklmnopqrstuvwxyz0123456789` (36 characters). Confirm the required alphabet, then use the exact same string on the coordinator and all workers for official results.

## Audit follow-up — 2026-12-13

The audit's five local code findings were confirmed and fixed:

- Chunk scheduling now checks that the worker session is still registered while holding the chunk lock, so a removed worker cannot receive a new lease during failure recovery.
- Search elapsed time begins when the first chunk is assigned, not when the coordinator starts waiting for workers.
- A SHA-256-verified `FOUND` result is accepted even if its chunk lease has become stale; the hash match is valid independently of chunk ownership.
- The finding worker sends one abort acknowledgement after it has stopped its local search. Other workers continue to acknowledge the coordinator's broadcast.
- The worker resets its advertised throughput after finishing a range, so idle workers report 0 H/s.

Post-fix local checks passed: all four standard vectors; stale-generation verified `FOUND` broadcasting `ABORT`; a 1.5-second delayed worker start excluded from search elapsed time (recorded 0.068 s); the finding worker's acknowledgement (1 ms coordinator-measured); 0 H/s on an idle-worker heartbeat; and the removed-worker assignment interleaving. These are local regressions, not physical-cluster proof. This repository still does not contain a committed automated test suite; these checks were run with temporary local harnesses.

## Follow-up fixes — 2026-12-13

- Chunk requests now carry the requesting `WorkerSession`; scheduling rejects a closed or replaced session even if a new connection has registered with the same worker ID.
- Heartbeats are applied only from the currently registered session. Registration/removal and timeout recovery share the chunk lock, and a timeout callback rechecks heartbeat age before removing the worker.
- Recovered ranges are split to the requesting worker's recommended size. The remaining range keeps its recovery metadata, and adjacent ranges retain exact coverage.

Focused local regression checks passed: a replaced session with the same worker ID could not reserve a chunk; stale heartbeats could not alter the replacement's metrics; a delayed timeout callback did not fail a worker with a fresh heartbeat; and a genuinely timed-out worker still had its active range recovered. A simulated worker at 500 H/s received a 1,000-candidate prefix of a recovered range; a 200,000 H/s worker received a 400,000-candidate prefix of the remainder; and the tail stayed contiguous with recovery metadata preserved. All four standard length-5 vectors also passed. These are local checks, not real-phone or physical-cluster performance measurements. Test harnesses were temporary; the repository still has no committed automated test suite.

The dashboard's device-form submission contained an incorrectly escaped newline in the embedded JavaScript text block, which stopped the page script from running and left live metrics at their placeholders. The newline is now escaped for JavaScript. A JDK 17 compile, live `/api/status` request, HTTP 200 dashboard response, and JavaScript syntax check passed locally.

## Refactor scope

The coordinator source is divided into `Coordinator.java` (shared state and chunk scheduling), `CoordinatorRuntime.java` (arguments and server lifecycle), and `CoordinatorProtocol.java` (worker protocol and search events). The launch class remains `coordinator.Coordinator`; the command-line format, network messages, dashboard API, and report data format are unchanged.

# Parallel & Distributed SHA-256 Search

Alexandria University · Distributed Systems · Fall 2026–2027

This Java 17 project searches a fixed-length candidate space using one coordinator and one or more workers. Each worker uses its local CPU cores. Workers connect to the coordinator over TCP, ask for chunks, report progress, and stop when a match is found.

## Run on three physical PCs

Use one PC as the coordinator and two separate PCs as workers. All three computers must be on the same reachable LAN or Wi-Fi network. Do not use localhost on a worker PC: `localhost` means that worker PC itself.

### 1. Prepare each PC

Install JDK 17 or newer. Copy or clone the same project version to all PCs. In PowerShell, from the project folder on each PC, compile:

```powershell
javac -encoding UTF-8 -d out (Get-ChildItem -Recurse src -Filter *.java | ForEach-Object { $_.FullName })
```

### 2. Start the coordinator on PC 1

Use the medium standard vector (`z9x2a`) for the demo. From PC 1's project folder, run:

```powershell
java -cp out coordinator.Coordinator 4bb69746315810346f5e4262a0c4e3bc5ee6e609625c9afee2b32b9e06fbd75f abcdefghijklmnopqrstuvwxyz0123456789 5 50000 50001
```

Find PC 1's LAN IPv4 address with `ipconfig`. Allow inbound TCP ports `50000` (workers) and `50001` (dashboard) through PC 1's firewall on the Private network. If the team Wi-Fi uses client isolation or a guest network, use another network where the PCs can reach each other.

### 3. Start one worker on each other PC

Replace `192.168.1.50` with PC 1's LAN IPv4 address. Run one command per worker, using a different name for each:

```powershell
java -cp out worker.Worker 192.168.1.50 50000 worker1 abcdefghijklmnopqrstuvwxyz0123456789 5 4bb69746315810346f5e4262a0c4e3bc5ee6e609625c9afee2b32b9e06fbd75f
```

```powershell
java -cp out worker.Worker 192.168.1.50 50000 worker2 abcdefghijklmnopqrstuvwxyz0123456789 5 4bb69746315810346f5e4262a0c4e3bc5ee6e609625c9afee2b32b9e06fbd75f
```

Every worker must use the same target hash, character set, and length as the coordinator. The coordinator rejects a worker with different search settings. The expected result is `z9x2a`.

### 4. Open the dashboard

On any PC on the same network, open `http://192.168.1.50:50001` using PC 1's IP. The dashboard shows coordinator state, connected workers, each worker's address and health, available cores, live hashes per second, heartbeat age, chunk assignments, events, and keyspace progress. It also provides a worker-command builder, per-device hardware form, note saving, and evidence downloads. Progress and throughput update about once per second.

The coordinator window should show workers connecting and chunks being assigned. Once any worker finds the password, the coordinator broadcasts `ABORT`; the workers stop their local search threads and exit.

After a search finishes, the terminal prints the result immediately and the dashboard remains available for 5 more seconds to capture the final status and worker table. The table keeps the latest details for every worker that joined, even after it disconnects; its health is shown as `DISCONNECTED`. The worker card shows **connected / seen** counts, for example `0 / 3` after all three workers finish. Press `Ctrl+C` in the coordinator terminal to close the dashboard sooner. You can change the capture period with `-Ddashboard.finishedGraceSeconds=30` before the class name, or set it to `0` to close immediately.

## How the program works

1. The coordinator maps every candidate to an integer index from `0` through `N^L - 1`, where `N` is the character-set size and `L` is the password length.
2. It divides the indexes into half-open ranges. The coordinator adapts each assignment to that worker's measured throughput, targeting about two seconds of work and clamping ranges between 1,000 and 500,000 candidates by default. It retains the last active throughput measurement for sizing even while the dashboard shows an idle worker at 0 H/s. A worker sends `READY`; the coordinator assigns the next available range. New and recovered ranges can be split to fit the requesting worker's current chunk size. Every split preserves the exact index ranges, so recovery does not create gaps or overlaps.
3. The worker splits that range across its available CPU cores. Each search thread owns its own `MessageDigest`, converts indexes back to strings, and compares SHA-256 hashes.
4. Workers send a heartbeat every second. It includes health, throughput, active chunk ID, and candidates checked in that chunk.
5. A completed range is reported as `NOTFOUND`. A matching candidate is reported as `FOUND`; the coordinator verifies it, broadcasts `ABORT`, and waits up to 900 ms for active workers' `ABORT_ACK` messages before closing their sockets.
6. If a worker disconnects or stops making progress for 15 seconds while holding a range, the coordinator requeues its unfinished range. A generation number changes when the range is reassigned, so an old `NOTFOUND` result cannot complete a newer assignment. The coordinator still accepts a `FOUND` result from a stale generation when its plaintext independently hashes to the configured target. The active-work lease timeout can be changed with `-Dsearch.chunk.leaseTimeoutMillis=<milliseconds>`.

## Source file map

- `src/coordinator/Coordinator.java` holds shared coordinator state, worker/chunk records, and throughput-based chunk scheduling.
- `src/coordinator/CoordinatorRuntime.java` parses the existing command-line arguments, builds the keyspace, starts the dashboard and failure detector, and owns server startup/shutdown.
- `src/coordinator/CoordinatorProtocol.java` handles worker registration, protocol messages, result verification, reassignment, and global cancellation.
- `src/coordinator/service/ChunkRecoveryManager.java` requeues unfinished chunks after worker failure; `ResultVerifier.java` validates reported matches.
- `src/fault_tolerance/` contains heartbeat state and the timeout detector.
- `src/worker/Worker.java` runs network and thread-pool work; `Util.java` maps indexes to candidates and hashes them.
- `src/coordinator/DashboardServer.java` serves the live dashboard and report APIs; `RunRecorder.java` stores run evidence; `ReportExport.java` creates the Markdown/CSV/JSONL/ZIP exports.

The coordinator remains launched with `coordinator.Coordinator` and the existing arguments. The worker protocol and dashboard API are unchanged by the source-file split.

## Useful protocol messages

| Direction | Message | Meaning |
| --- | --- | --- |
| Worker → coordinator | `HELLO <name> <cores> <length> <hash> <base64-charset> [base64-environment]` | Register and confirm matching search settings; environment metadata is optional for older clients |
| Worker → coordinator | `READY` | Request a range |
| Coordinator → worker | `TASK <id> <generation> <from> <to>` | Search indexes in `[from, to)` |
| Worker → coordinator | `HEARTBEAT <cores> <hps> <chunkId> <checked>` | Health, throughput, and active progress; `chunkId` is `-1` while idle |
| Worker → coordinator | `RESULT <id> <generation> NOTFOUND` | Range completed without a match |
| Worker → coordinator | `RESULT <id> <generation> FOUND <password>` | Candidate found |
| Coordinator → workers | `ABORT` / `NOTFOUND` | Stop after a match / stop after full exhaustion |

## Test vectors

Use the default character set `abcdefghijklmnopqrstuvwxyz0123456789` and length `5`.

The assignment PDF's alphabet example is printed as `abcdefgijklmnopqrstuvwxyz0123456789`, which omits `h` and has 35 characters even though it says `N = 36`. The commands in this README use the 36-character alphabet above. Confirm the intended alphabet with the instructor before collecting official measurements; coordinator and workers must use the same exact string.

| Case | Target hash | Expected result |
| --- | --- | --- |
| Lower bound | `ed968e840d10d2d313a870bc131a4e2c311d7ad09bdf32b3418147221f51a6e2` | `aaaaa` |
| Medium | `4bb69746315810346f5e4262a0c4e3bc5ee6e609625c9afee2b32b9e06fbd75f` | `z9x2a` |
| Upper bound | `fd5f56b40a79a385708428e7b32ab996a681080a166a2206e750eb4819186145` | `99999` |
| Exhaustion | 64 zeroes | `NOT FOUND` after searching the full space |

The live course stress test and the required performance comparison must be run on the team's physical PCs. Local multi-process runs are useful for checking protocol behavior, but do not count as distinct physical nodes for grading.

Local checks on 2026-12-09 passed for all four vectors, two-worker cancellation, dashboard live metrics, forced disconnect recovery, and heartbeat-timeout recovery. Recovery reassigned the failed range with generation 2. The physical cluster speedup and cancellation deadline still need to be measured on the team's PCs.

## Current scope

Implemented: parallel local search, dynamic worker registration, throughput-based chunk sizing, heartbeats, worker failure recovery, global cancellation, configuration checks, and the monitoring dashboard. An Android phone can run the Java worker in Termux using the same charset, length, and target hash as the coordinator. A browser-based JavaScript/WebSocket worker is not included.

### Automatic report evidence recorder

The coordinator now starts recording automatically. It assigns a unique ID to each coordinator process, classifies the four standard length-5 vectors from their actual hash/length/alphabet, records a status sample every second, and logs assignment sizes, worker connections, recovery events, and ABORT acknowledgements. Search elapsed time starts when the coordinator assigns the first chunk, so time spent waiting for a worker to connect is excluded. Unknown configurations remain `Custom / Unclassified Run`. Disconnect and heartbeat-timeout events automatically label the run as the corresponding recovery test. Markdown and ZIP exports summarize observed adaptive assignment sizes by run and worker, including a phone worker when the coordinator has size-bearing assignment events. Older records that did not save assignment sizes cannot be reconstructed.

Evidence is appended on the coordinator PC under `report-data/runs.jsonl` and `report-data/samples.csv`. It survives dashboard refreshes and later coordinator runs. The folder is ignored by Git so private machine details and measurements are not accidentally committed. The Markdown and ZIP summarize measured speedups and chunk-size runs, observed adaptive chunk sizes per worker, and recorded recovery/cancellation events. The ZIP includes `speedup-chart.svg` plus a Markdown report with concise protocol explanations. Saved notes and manually entered per-device model, processor, physical-core, installed-memory, and OS details are tied to the active run. Dashboard screenshots are not embedded in the ZIP; capture and save those separately with the report evidence. The export cannot establish that devices were physically distinct or create evidence for tests that were never run.

After the coordinator exits, export the accumulated history from the same project folder with `java -cp out coordinator.ReportExport zip`. Replace `zip` with `md`, `csv`, or `jsonl`; an optional second argument chooses an output path. This reads the saved history and does not start another search. For a recovery run that will not finish its full search, press Ctrl+C in the coordinator terminal after collecting the recovery evidence; the shutdown hook records a final `STOPPED` result before the export. A forced process kill may not run that hook.

Optionally label a run from its actual physical setup by placing a Java property before `-cp`, for example:

```powershell
java -Dreport.label="2 devices" -cp out coordinator.Coordinator <TARGET_HASH> <CHARSET> <LENGTH> 50000 50001
```

The label is descriptive only; it does not verify physical devices or calculate a speedup. For the assignment's physical-device speedup, run separate exhaustion searches with one, two, three, and all available distinct worker PCs. Keep the coordinator setup, target, alphabet, length, and worker settings the same; only add/remove physical workers between runs. Add `-Dreport.label="1 device"`, `"2 devices"`, `"3 devices"`, or the actual full-team count such as `"4 devices"` before `-cp` on each coordinator command. The number means distinct physical worker devices actually hashing; list the coordinator separately in the hardware table. Wait for `EXHAUSTED` in every run. Compare elapsed times with `speedup = one-device elapsed / multi-device elapsed`. Do not use simulated workers on one PC as physical-device evidence.

Count only real computers that performed worker computation, and enter each device's actual model, processor, physical cores, installed RAM, and OS in the dashboard's device form. Java reports the hostname when available, OS, architecture, JVM-visible processors, and JVM maximum heap; JVM processor count and heap are not the same as physical core count and installed RAM. Do not report the official length-6 stress case as passed until it has been run with the instructor's live hash on the physical cluster.

For a controlled chunk-size experiment, keep the same exhausted search and hardware, and run separate coordinator processes with fixed minimum and maximum sizes. Example for 100,000 candidates:

```powershell
java -Dsearch.chunk.min=100000 -Dsearch.chunk.max=100000 -Dreport.label="1 device chunk 100k" -cp out coordinator.Coordinator 0000000000000000000000000000000000000000000000000000000000000000 abcdefghijklmnopqrstuvwxyz0123456789 5 50000 50001
```

Repeat with both chunk values set to `250000`, `500000`, and (optionally) `1000000`. Use the same target, physical worker set, thread settings, and network for every size; wait for exhaustion each time. Smaller chunks reduce the amount of work held by a slow worker but increase assignment/message overhead. Larger chunks reduce that overhead but can make other workers wait longer for a slow device's final chunk. The Markdown export summarizes completed exhaustion runs by configured chunk range, elapsed time, and assignments so you can discuss the measured tradeoff. The completion time excludes the coordinator's short dashboard shutdown delay. The export calculates speedups from completed exhaustion runs whose labels state physical-device counts and marks runs without an end record as incomplete. Use `-Dreport.label="1 thread"` and `-Dreport.label="8 threads"` to summarize single-machine thread comparisons, while setting the worker thread count with `-Dworker.threads=1` or `-Dworker.threads=8` on the worker command.

### Run an Android worker with Termux

Install Termux, then run:

```sh
pkg update -y
pkg install openjdk-17 git -y
git clone https://github.com/astroelaa/dis_project.git
cd dis_project
mkdir -p out
javac -encoding UTF-8 -d out src/worker/Util.java src/worker/Worker.java
java -cp out worker.Worker <COORDINATOR_IP> 50000 MOBILE-01 <CHARSET> <LENGTH> <TARGET_SHA256>
```

Replace the placeholders with the coordinator's current LAN IP and the exact same charset, length, and target hash used by that run. Keep Termux open during the search. The coordinator starts unknown workers with a 1,000-candidate probe, then adapts later assignments from their reported throughput. Default chunks range from 1,000 to 500,000 candidates and target about two seconds; a slow phone can receive smaller pieces of a recovered PC range. Measure throughput on the actual phone because identical chunk durations cannot be guaranteed across different devices.

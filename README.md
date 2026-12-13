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

On any PC on the same network, open `http://192.168.1.50:50001` using PC 1's IP. The dashboard shows coordinator state, connected workers, each worker's address and health, available cores, live hashes per second, heartbeat age, and keyspace progress. Progress and throughput update with worker heartbeats, about once per second.

The coordinator window should show workers connecting and chunks being assigned. Once any worker finds the password, the coordinator broadcasts `ABORT`; the workers stop their local search threads and exit.

## How the program works

1. The coordinator maps every candidate to an integer index from `0` through `N^L - 1`, where `N` is the character-set size and `L` is the password length.
2. It divides the indexes into half-open ranges. The coordinator adapts each assignment to the worker's measured throughput, targeting about two seconds of work and clamping ranges between 50,000 and 500,000 candidates. A worker sends `READY`; the coordinator assigns the next available range. Every split preserves the exact index ranges, so recovery can reassign unfinished work without gaps or overlaps.
3. The worker splits that range across its available CPU cores. Each search thread owns its own `MessageDigest`, converts indexes back to strings, and compares SHA-256 hashes.
4. Workers send a heartbeat every second. It includes health, throughput, active chunk ID, and candidates checked in that chunk.
5. A completed range is reported as `NOTFOUND`. A matching candidate is reported as `FOUND`; the coordinator verifies it and broadcasts `ABORT`.
6. If a worker disconnects, the coordinator requeues its unfinished range. A generation number changes when the range is reassigned, so an old result cannot complete a newer assignment.

## Useful protocol messages

| Direction | Message | Meaning |
| --- | --- | --- |
| Worker → coordinator | `HELLO <name> <cores> <length> <hash> <base64-charset>` | Register and confirm matching search settings |
| Worker → coordinator | `READY` | Request a range |
| Coordinator → worker | `TASK <id> <generation> <from> <to>` | Search indexes in `[from, to)` |
| Worker → coordinator | `HEARTBEAT <cores> <hps> <chunkId> <checked>` | Health, throughput, and active progress; `chunkId` is `-1` while idle |
| Worker → coordinator | `RESULT <id> <generation> NOTFOUND` | Range completed without a match |
| Worker → coordinator | `RESULT <id> <generation> FOUND <password>` | Candidate found |
| Coordinator → workers | `ABORT` / `NOTFOUND` | Stop after a match / stop after full exhaustion |

## Test vectors

Use the default character set `abcdefghijklmnopqrstuvwxyz0123456789` and length `5`.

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

The coordinator now starts recording automatically. It assigns a unique ID to each coordinator process, classifies the four standard length-5 vectors from their actual hash/length/alphabet, records a status sample every second, and logs assignment sizes, worker connections, recovery events, and ABORT acknowledgements. Unknown configurations remain `Custom / Unclassified Run`. Disconnect and heartbeat-timeout events automatically label the run as the corresponding recovery test.

Evidence is appended on the coordinator PC under `report-data/runs.jsonl` and `report-data/samples.csv`. It survives dashboard refreshes and later coordinator runs. The folder is ignored by Git so private machine details and measurements are not accidentally committed. The dashboard can download the accumulated evidence as Markdown, CSV, JSONL, or ZIP. Saved notes are appended to the JSONL history. Dashboard screenshots are not embedded in the ZIP; capture and save those separately with the report evidence.

After the coordinator exits, export the accumulated history from the same project folder with `java -cp out coordinator.ReportExport zip`. Replace `zip` with `md`, `csv`, or `jsonl`; an optional second argument chooses an output path. This reads the saved history and does not start another search. For a recovery run that will not finish its full search, press Ctrl+C in the coordinator terminal after collecting the recovery evidence; the shutdown hook records a final `STOPPED` result before the export. A forced process kill may not run that hook.

Optionally label a run from its actual physical setup by placing a Java property before `-cp`, for example:

```powershell
java -Dreport.label="2 physical worker PCs" -cp out coordinator.Coordinator <TARGET_HASH> <CHARSET> <LENGTH> 50000 50001
```

The label is descriptive only; it does not verify physical devices or calculate a speedup. Count only real computers that performed worker computation, and record each device's actual model, physical cores, RAM, and OS in dashboard notes. Java reports the OS, architecture, JVM-visible processors, and JVM maximum heap where available; JVM processor count and heap are not the same as physical core count and installed RAM. Do not report the official length-6 stress case as passed until it has been run with the instructor's live hash on the physical cluster.

For a controlled chunk-size experiment, keep the same exhausted search and hardware, and run separate coordinator processes with fixed minimum and maximum sizes. Example for 100,000 candidates:

```powershell
java -Dsearch.chunk.min=100000 -Dsearch.chunk.max=100000 -Dreport.label="1 device chunk 100k" -cp out coordinator.Coordinator 0000000000000000000000000000000000000000000000000000000000000000 abcdefghijklmnopqrstuvwxyz0123456789 5 50000 50001
```

Repeat with both chunk values set to `250000`, `500000`, and (optionally) `1000000`. Repeat each setting on the same device setup. The Markdown export summarizes completed exhaustion runs by configured chunk range. The completion time excludes the coordinator's short dashboard shutdown delay. For distributed speedup, label runs `1 device`, `2 devices`, and `3 devices`; only count distinct physical computers that actually ran workers. The Markdown export calculates means and speedups from completed exhaustion runs whose labels state those counts. It also marks runs without an end record as incomplete. Use `-Dreport.label="1 thread"` and `-Dreport.label="8 threads"` to summarize single-machine thread comparisons, while setting the worker thread count with `-Dworker.threads=1` or `-Dworker.threads=8` on the worker command.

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

Replace the placeholders with the coordinator's current LAN IP and the exact same charset, length, and target hash used by that run. Keep Termux open during the search. The coordinator starts unknown workers with a short probe range, then adapts later assignments from their reported throughput. Chunks range from 50,000 to 500,000 candidates, target about two seconds of work, and recovered ranges are reassigned intact.

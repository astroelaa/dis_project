# Distributed SHA-256 Hash Cracker
**Alexandria University — Faculty of Science**  
**Distributed Systems (Fall 2026-2027)**

A fault-tolerant, parallel and distributed SHA-256 brute-force cracker implemented in Java using TCP sockets and multi-core thread pools.

---

## Architecture Overview

The system uses a **Master-Worker (Coordinator-Worker)** architecture designed to run across 3 physical machines:
* **1 Coordinator (Master Node):** Partitions the keyspace ($N^L$ space) into discrete chunks, tracks chunk leases (fault tolerance), distributes tasks dynamically, and broadcasts global cancellation signals.
* **2 Workers (Compute Nodes):** Connect over the local network, partition assigned chunks across all available local CPU cores via `ExecutorService`, maintain thread-safe independent `MessageDigest` instances, and listen asynchronously for `ABORT` / `NOTFOUND` commands on a dedicated socket reader thread.

```
                     +---------------------------------------+
                     |          Coordinator (PC 1)           |
                     |   Chunk Queue + Lease Heartbeats      |
                     +-------------------▲-------------------+
                                         │
                         +---------------+---------------+
                         │                               │
                TCP Port 50000                  TCP Port 50000
                         │                               │
            +------------▼-----------+      +------------▼-----------+
            |    Worker 1 (PC 2)     |      |    Worker 2 (PC 3)     |
            | Multi-threaded Engine  |      | Multi-threaded Engine  |
            +------------------------+      +------------------------+
```

---

## Network Protocol

Plain text commands over TCP sockets:

| Direction | Command | Description |
| :--- | :--- | :--- |
| **Worker $\rightarrow$ Coord** | `HELLO <name>` | Dynamic worker registration on connect |
| **Worker $\rightarrow$ Coord** | `READY` | Request a new search chunk |
| **Coord $\rightarrow$ Worker** | `TASK <id> <from> <to>` | Numeric search range assignment |
| **Worker $\rightarrow$ Coord** | `RESULT <id> FOUND <str>` | Match discovered |
| **Worker $\rightarrow$ Coord** | `RESULT <id> NOTFOUND` | Assigned chunk yielded no match |
| **Coord $\rightarrow$ Worker** | `ABORT` | Broadcast: halt all computation in < 1 second |
| **Coord $\rightarrow$ Worker** | `NOTFOUND` | Broadcast: entire keyspace exhausted, exit cleanly |
| **Coord $\rightarrow$ Worker** | `DONE` | No chunks available right now, retry shortly |

---

## Compilation

On any machine with JDK 17+ installed:

```bash
javac Util.java Worker.java Coordinator.java
```

---

## Execution Guide (3 Physical Devices)

### 1. Start the Coordinator (PC 1)
```bash
java Coordinator <TARGET_HASH> [CHARSET] [LENGTH] [PORT]
```
*Example (running target `z9x2a` on port 50000):*
```bash
java Coordinator 4bb69746315810346f5e4262a0c4e3bc5ee6e609625c9afee2b32b9e06fbd75f abcdefghijklmnopqrstuvwxyz0123456789 5 50000
```

### 2. Start Worker 1 (PC 2)
```bash
java Worker <COORDINATOR_IP> 50000 worker1 abcdefghijklmnopqrstuvwxyz0123456789 5 <TARGET_HASH>
```

### 3. Start Worker 2 (PC 3)
```bash
java Worker <COORDINATOR_IP> 50000 worker2 abcdefghijklmnopqrstuvwxyz0123456789 5 <TARGET_HASH>
```

---

## Standard Test Vectors

Verified against the course specification:

| Test Case | Length | Target Hash | Plaintext | Status |
| :--- | :---: | :--- | :---: | :---: |
| **Lower bound** | 5 | `ed968e840d10d2d313a870bc131a4e2c311d7ad09bdf32b3418147221f51a6e2` | `aaaaa` | **PASSED** |
| **Medium run** | 5 | `4bb69746315810346f5e4262a0c4e3bc5ee6e609625c9afee2b32b9e06fbd75f` | `z9x2a` | **PASSED** |
| **Upper bound** | 5 | `fd5f56b40a79a385708428e7b32ab996a681080a166a2206e750eb4819186145` | `99999` | **PASSED** |
| **Exhaustion** | 5 | `0000000000000000000000000000000000000000000000000000000000000000` | `NOT_FOUND` | **PASSED** |
| **Fault Tolerance** | 5 | Mid-chunk process termination (`kill -9`) | `acff2` | **PASSED** |

---

## Key Features

1. **Thread-Safe Multi-core Execution:** Each compute thread allocates its own `MessageDigest` instance to eliminate lock contention.
2. **Sub-second Global Cancellation:** Background socket reader thread listens continuously for `ABORT`/`NOTFOUND` signals while compute threads poll the cancellation flag every 4,096 iterations.
3. **Fault Tolerance:** 20-second lease timeout automatically reclaims and re-queues orphaned chunks if a worker disconnects or crashes mid-computation.

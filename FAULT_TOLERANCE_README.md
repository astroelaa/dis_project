# Fault Tolerance in Distributed Password Cracker

## Overview

This project implements a distributed SHA-256 password-cracking system using Java TCP sockets.

The **Fault Tolerance** mechanism ensures that the distributed search can continue even if a worker crashes, disconnects, or stops sending heartbeats.

Instead of losing the work assigned to a failed worker, the Coordinator detects the failure and reassigns unfinished chunks to available workers.

The system also supports **Global Cancellation**, allowing all workers to stop searching immediately when the target password is found.

---

## 1. Fault Tolerance Architecture

The fault tolerance implementation is based on communication between the Coordinator and connected Workers.

### Main Components

| Component | Responsibility |
|---|---|
| `Coordinator` | Manages workers, assigns chunks, monitors their progress, and coordinates recovery. |
| `Worker` | Executes assigned chunks and periodically sends heartbeat messages. |
| `HeartbeatMonitor` | Monitors heartbeat activity from connected workers. |
| `FailureDetector` | Determines worker status and detects suspected or confirmed failures. |
| `WorkerStatus` | Represents the current state of a worker. |
| `ChunkRecoveryManager` | Handles recovery and reassignment of unfinished chunks. |

### Worker Status Monitoring

The failure detection mechanism uses heartbeat messages to monitor worker availability.

A connected worker periodically sends a `HEARTBEAT` message to the Coordinator.

The Coordinator uses these messages to determine whether the worker is still active.

The worker status can transition through the following states:

- **ACTIVE:** The worker is connected and sending heartbeats.
- **SUSPECTED:** The worker has stopped sending heartbeats within the expected interval.
- **FAILED:** The worker has exceeded the failure detection timeout.

This approach helps the Coordinator detect failures even when the TCP connection has not been closed.

---

## 2. Heartbeat Mechanism

Heartbeats are periodic messages sent from each Worker to the Coordinator.

The Worker uses a scheduled task to send heartbeat messages at regular intervals.

```java
heartbeatScheduler.scheduleAtFixedRate(
    () -> send(out, outputLock, "HEARTBEAT"),
    0,
HEARTBEAT_INTERVAL_MS,
TimeUnit.MILLISECONDS
);
```

The Coordinator monitors the last heartbeat received from each worker.

If a worker stops sending heartbeats, the failure detection mechanism changes its status to `SUSPECTED`, then to `FAILED` if the timeout continues.

**Why are heartbeats important?**

A TCP connection alone does not guarantee that a worker is still functioning correctly. A worker may become unresponsive while its connection remains open.

Heartbeats provide an additional mechanism for detecting this situation.

---

## 3. Chunk Recovery and Reassignment

The Coordinator divides the password keyspace into smaller chunks and dynamically assigns them to available workers.

Each chunk represents a specific range of candidate passwords.

When a worker fails:

1. The Coordinator detects that the worker is no longer active.
2. The failed worker is marked as `FAILED`.
3. The Coordinator identifies the unfinished chunks assigned to that worker.
4. These chunks are returned to the available work queue.
5. Another worker can receive the recovered chunks.
6. The reassigned chunk receives an updated generation number.

### Generation Numbers

Generation numbers help distinguish between different assignments of the same chunk.

For example:

```text
Assigned chunk 51 (generation 1) to worker1

Worker1 failed.

Recovered chunk 51 from failed worker worker1

Assigned chunk 51 (generation 2) to worker2
```

The generation number identifies the newer assignment and helps the Coordinator distinguish it from an older assignment.

**Important:** Completed chunks do not need to be recovered. Only unfinished work is reassigned.

---

## 4. Global Cancellation

Global Cancellation ensures that all workers stop searching as soon as the target password is found.

When a worker discovers the correct password:

1. The Worker sends the result to the Coordinator.
2. The Coordinator accepts the result.
3. The Coordinator broadcasts an `ABORT` message to the connected workers.
4. Each Worker receives the message and sets its cancellation flag.
5. Worker threads periodically check this flag and stop their computation.
6. The Worker shuts down its execution resources and exits.

### Worker-Side Cancellation

The Worker uses a shared cancellation flag:

```java
static volatile boolean globalCancelled = false;
```

The parallel search checks this flag periodically:

```java
if (globalCancelled) {
        return;
        }
```

This allows multiple threads inside the same Worker to stop without waiting for their entire assigned ranges to finish.

The cancellation flag is shared between threads, so changes made by the communication thread become visible to the searching threads.

---

## 5. Failure Detection and Recovery Testing

The following tests were performed locally to verify the fault tolerance implementation.

### Test 1: Worker Crash / Disconnection

**Objective:** Verify that unfinished chunks are recovered after a worker disconnects.

**Procedure:**

1. Start the Coordinator.
2. Connect a Worker and allow it to receive chunks.
3. Terminate the Worker while it is processing.
4. Observe the Coordinator's recovery behavior.
5. Connect another Worker.

**Expected behavior:**

- The Coordinator detects the disconnection.
- Unfinished chunks are recovered.
- Another Worker receives the recovered work.

**Observed output:**

```text
Recovered chunk 58 from failed worker worker1
Worker disconnected...

Assigned chunk 51 (generation 2) to worker2
```

**Result:** PASS

### Test 2: Heartbeat Timeout

**Objective:** Verify that the Coordinator detects an unresponsive worker even if its TCP connection remains open.

**Procedure:**

1. Start the Coordinator.
2. Connect a Worker with heartbeat transmission disabled for testing.
3. Keep the TCP connection open.
4. Wait for the heartbeat timeout.
5. Connect a replacement Worker.

**Expected behavior:**

- The worker becomes `SUSPECTED`.
- The worker eventually becomes `FAILED`.
- Its unfinished chunks are recovered.
- Another Worker receives the recovered chunks.

**Observed output:**

```text
Worker silent-worker status: SUSPECTED

Worker silent-worker status: FAILED

Recovered chunk 4 from failed worker silent-worker

Worker silent-worker heartbeat timeout. Recovered chunks: 1

Assigned chunk 4 (generation 2) to replacement-worker
```

**Result:** PASS

### Test 3: Global Cancellation

**Objective:** Verify that all connected workers stop searching after the password is found.

**Procedure:**

1. Start the Coordinator.
2. Connect two Workers.
3. Run the medium test vector.
4. Wait until one Worker finds the password.
5. Verify that both Workers receive the `ABORT` message and terminate their searches.

**Observed output:**

Worker 1:

```text
FOUND PASSWORD: z9x2a
ABORT received from Coordinator.
Global cancellation completed in 4 ms
```

Worker 2:

```text
ABORT received from Coordinator.
Global cancellation completed in 103 ms
```

**Result:** PASS

Both workers completed cancellation in less than the required one-second limit, measured from receiving the `ABORT` message until shutdown.

---

## 6. Standard Test Vectors

The following standard test cases were also executed to verify the search behavior and boundary handling.

| Test | Expected Password / Result | Result |
|---|---|---|
| Lower Bound | `aaaaa` | PASS |
| Medium Run | `z9x2a` | PASS |
| Upper Bound | `99999` | PASS |
| Exhaustion | `NOT FOUND` | PASS |

The Upper Bound test uses the complete SHA-256 hash of `99999`:

```text
fd5f56b40a79a385708428e7b32ab996a681080a166a2206e750eb4819186145
```

The Exhaustion test uses an all-zero SHA-256 target hash to verify that the system terminates cleanly when no password matches.

---

## 7. Running the Project

### Requirements

- Java JDK 17 or later.
- TCP network connectivity between the Coordinator and Workers.
- The source code compiled into the `out` directory.

### Compile

Run the following command from the project root directory:

```powershell
javac -d out (Get-ChildItem -Recurse src -Filter *.java | ForEach-Object { $_.FullName })
```

### Start the Coordinator

```powershell
java -cp out coordinator.Coordinator <targetHash> <charset> <length> <port>
```

Example:

```powershell
java -cp out coordinator.Coordinator 0000000000000000000000000000000000000000000000000000000000000000 abcdefghijklmnopqrstuvwxyz 7 50000
```

### Start a Worker

```powershell
java -cp out worker.Worker <host> <port> <workerName> <charset> <length> <targetHash>
```

Example:

```powershell
java -cp out worker.Worker localhost 50000 worker1 abcdefghijklmnopqrstuvwxyz 7 0000000000000000000000000000000000000000000000000000000000000000
```

For a multi-machine setup, replace `localhost` with the Coordinator machine's reachable IP address.

---

## 8. Current Testing Status

| Feature | Local Testing |
|---|---|
| Worker disconnection detection | PASS |
| Heartbeat timeout detection | PASS |
| Unfinished chunk recovery | PASS |
| Chunk reassignment | PASS |
| Generation number update | PASS |
| Global cancellation | PASS |
| Cancellation under one second after ABORT reception | PASS |
| Standard boundary and exhaustion test vectors | PASS |
| Physical multi-device failure demonstration | Pending |

The local tests verify the fault tolerance behavior. The physical multi-device demonstration and cluster-level performance measurements must be performed using the team's actual machines.

---

## Conclusion

The implemented fault tolerance mechanism improves the reliability of the distributed password cracker by preventing unfinished work from being permanently lost when a Worker fails.

Through heartbeat monitoring, failure detection, chunk recovery, and reassignment, the Coordinator can continue the search using the remaining available workers.

Global Cancellation also ensures that unnecessary computation stops across connected workers once the target password is found.
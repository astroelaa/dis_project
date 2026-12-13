package coordinator;

import fault_tolerance.WorkerStatus;
import fault_tolerance.FailureDetector;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Locale;

/** Handles worker registration, messages, chunk assignment, results, and failures. */
final class CoordinatorProtocol {
    private CoordinatorProtocol() {}

    static void handleWorker(Socket socket) {
        Coordinator.WorkerSession session = null;
        try {
            BufferedReader in = new BufferedReader(new InputStreamReader(
                    socket.getInputStream(), StandardCharsets.UTF_8));
            PrintWriter out = new PrintWriter(socket.getOutputStream(), true, StandardCharsets.UTF_8);
            String hello = in.readLine();
            if (hello == null || !hello.startsWith("HELLO ")) return;
            String[] helloParts = hello.split(" ");
            String workerId = helloParts.length >= 2 ? helloParts[1].trim() : "";
            if (workerId.isEmpty()) return;
            if ((helloParts.length != 6 && helloParts.length != 7) || !configurationMatches(helloParts)) {
                out.println("ERROR SEARCH_CONFIGURATION_MISMATCH");
                return;
            }

            session = new Coordinator.WorkerSession(workerId, socket, out);
            readEnvironment(session, helloParts);
            readCoreCount(session, helloParts);
            boolean registered;
            synchronized (Coordinator.chunks) {
                registered = !Coordinator.workers.containsKey(workerId);
                if (registered) {
                    Coordinator.heartbeatMonitor.register(workerId);
                    Coordinator.workers.put(workerId, session);
                    Coordinator.workerHistory.put(workerId, session);
                }
            }
            if (!registered) {
                session.send("ERROR DUPLICATE_WORKER_ID");
                return;
            }
            recordConnection(session);
            System.out.println("Connected: " + workerId + " from " + socket.getRemoteSocketAddress());
            readWorkerMessages(in, session);
        } catch (IOException e) {
            // The disconnect path below requeues unfinished work.
        } catch (RuntimeException e) {
            System.err.println("Invalid message from worker: " + e.getMessage());
        } finally {
            if (session != null) failWorker(session.workerId, session, "disconnected");
            else try { socket.close(); } catch (IOException ignored) {}
        }
    }

    private static void readEnvironment(Coordinator.WorkerSession session, String[] parts) {
        if (parts.length != 7) return;
        try {
            session.environment = new String(Base64.getDecoder().decode(parts[6]), StandardCharsets.UTF_8);
        } catch (IllegalArgumentException ignored) {
            session.environment = "metadata unavailable";
        }
    }

    private static void readCoreCount(Coordinator.WorkerSession session, String[] parts) {
        try { session.cores = Integer.parseInt(parts[2]); }
        catch (NumberFormatException ignored) { session.cores = 0; }
    }

    private static void recordConnection(Coordinator.WorkerSession session) {
        Coordinator.recordEvent("Connected worker " + session.workerId + " from " + session.socket.getRemoteSocketAddress()
                + "; cores=" + session.cores + "; connectedWorkerCount=" + Coordinator.workers.size()
                + "; totalWorkerThreads=" + Coordinator.workers.values().stream().mapToInt(worker -> worker.cores).sum()
                + "; environment=" + session.environment);
    }

    private static void readWorkerMessages(BufferedReader in, Coordinator.WorkerSession session) throws IOException {
        String line;
        while ((line = in.readLine()) != null) {
            if ((Coordinator.found.get() || Coordinator.exhausted.get()) && !line.startsWith("ABORT_ACK ")) continue;
            switch (line.split(" ", 2)[0]) {
                case "HEARTBEAT" -> {
                    updateHeartbeat(session, line);
                }
                case "READY" -> assignNextChunk(session);
                case "RESULT" -> handleResult(session.workerId, line);
                case "ABORT_ACK" -> handleAbortAck(session, line);
                default -> { }
            }
        }
    }

    private static void assignNextChunk(Coordinator.WorkerSession session) {
        Coordinator.Chunk chunk = Coordinator.nextChunk(session);
        if (chunk == null) {
            session.send("DONE");
            return;
        }
        session.activeChunkId = chunk.id;
        session.activeChunkSize = chunk.to - chunk.from;
        session.chunkProgress = 0;
        session.progressChunkId = chunk.id;
        session.lastReportedProgress = 0;
        session.lastProgressMillis = System.currentTimeMillis();
        chunk.lastAssignedSize = chunk.to - chunk.from;
        Coordinator.observedChunkSizes.add(chunk.lastAssignedSize);
        if (Coordinator.reportRecorder != null) Coordinator.reportRecorder.markSearchStarted();
        session.send("TASK " + chunk.id + " " + chunk.generation + " " + chunk.from + " " + chunk.to);
        long chunkSize = chunk.to - chunk.from;
        System.out.println("Assigned chunk " + chunk.id + " (generation " + chunk.generation
                + ", size " + chunkSize + ") to " + session.workerId);
        String recovery = chunk.recoveredFromWorkerId == null ? "" : " recoveredFrom=" + chunk.recoveredFromWorkerId
                + " recoveryMs=" + Math.max(0, System.currentTimeMillis() - chunk.recoveryStartedMillis);
        Coordinator.recordEvent("Assigned chunk " + chunk.id + " generation " + chunk.generation
                + " size " + chunkSize + " to " + session.workerId + recovery);
        chunk.recoveredFromWorkerId = null;
        chunk.recoveryStartedMillis = 0;
    }

    private static boolean configurationMatches(String[] parts) {
        try {
            int length = Integer.parseInt(parts[3]);
            String hash = parts[4].toLowerCase(Locale.ROOT);
            String charset = new String(Base64.getDecoder().decode(parts[5]), StandardCharsets.UTF_8);
            return length == Coordinator.configuredLength && hash.equals(Coordinator.configuredHash)
                    && charset.equals(Coordinator.configuredCharset);
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    static void handleResult(String workerId, String line) {
        String[] parts = line.split(" ", 5);
        if (parts.length < 4) {
            System.out.println("Ignored malformed result from " + workerId + ": " + line);
            return;
        }
        long chunkId;
        long generation;
        try {
            chunkId = Long.parseLong(parts[1]);
            generation = Long.parseLong(parts[2]);
        } catch (NumberFormatException e) {
            System.out.println("Ignored malformed result from " + workerId + ": " + line);
            return;
        }
        String resultType = parts[3];
        if ((resultType.equals("FOUND") && parts.length < 5)
                || (!resultType.equals("FOUND") && !resultType.equals("NOTFOUND"))) {
            System.out.println("Ignored malformed/unknown result from " + workerId + ": " + line);
            return;
        }
        if (resultType.equals("FOUND") && !Coordinator.resultVerifier.verify(parts[4])) {
            System.out.println("Ignored invalid password result from " + workerId);
            return;
        }

        Coordinator.Chunk chunk = matchingChunk(workerId, chunkId, generation);
        if (chunk == null) {
            if (resultType.equals("FOUND")) {
                acceptMatch(parts[4], workerId);
                return;
            }
            System.out.println("Ignored stale/invalid result from " + workerId + " for chunk " + chunkId);
            return;
        }
        Coordinator.WorkerSession worker = Coordinator.workers.get(workerId);
        if (worker != null) {
            worker.activeChunkSize = 0;
            worker.activeChunkId = -1;
            worker.chunkProgress = 0;
            worker.progressChunkId = -1;
            worker.lastReportedProgress = 0;
        }
        Coordinator.recordEvent("Completed chunk " + chunkId + " generation " + generation + " by " + workerId);
        if (resultType.equals("FOUND")) acceptMatch(parts[4], workerId);
        else completeSearchIfDone();
    }

    private static Coordinator.Chunk matchingChunk(String workerId, long chunkId, long generation) {
        synchronized (Coordinator.chunks) {
            for (Coordinator.Chunk chunk : Coordinator.chunks) {
                if (chunk.id != chunkId) continue;
                if (!chunk.assigned || chunk.done || !workerId.equals(chunk.ownerWorkerId)
                        || chunk.generation != generation) return null;
                chunk.done = true;
                chunk.assigned = false;
                chunk.ownerWorkerId = null;
                return chunk;
            }
        }
        return null;
    }

    private static void acceptMatch(String plaintext, String finderId) {
        Coordinator.foundPlaintext = plaintext;
        Coordinator.searchFinishedNanos = System.nanoTime();
        Coordinator.found.set(true);
        Coordinator.abortBroadcastNanos = System.nanoTime();
        Coordinator.recordEvent("FOUND " + plaintext + " by " + finderId + "; ABORT broadcast started");
        List<Coordinator.WorkerSession> sessions = new ArrayList<>(Coordinator.workers.values());
        Coordinator.prepareAbortAcknowledgements(sessions);
        sessions.forEach(session -> session.send("ABORT"));
        Coordinator.closeServer();
    }

    private static void completeSearchIfDone() {
        if (!Coordinator.allChunksDone()) return;
        Coordinator.searchFinishedNanos = System.nanoTime();
        Coordinator.exhausted.set(true);
        Coordinator.recordEvent("EXHAUSTED: all chunks completed");
        broadcast("NOTFOUND");
        Coordinator.closeServer();
    }

    static void onWorkerStatusChanged(String workerId, WorkerStatus status) {
        if (status != WorkerStatus.FAILED) {
            Coordinator.recordEvent("Worker " + workerId + " status " + status);
            System.out.println("Worker " + workerId + " status: " + status);
            return;
        }
        synchronized (Coordinator.chunks) {
            Coordinator.WorkerSession session = Coordinator.workers.get(workerId);
            if (session == null) return;
            boolean heartbeatExpired = Coordinator.heartbeatMonitor.elapsedMillis(workerId) >= FailureDetector.FAILED_AFTER_MS;
            boolean leaseExpired = Coordinator.chunkLeaseExpired(workerId);
            if (!heartbeatExpired && !leaseExpired) {
                Coordinator.heartbeatMonitor.setStatus(workerId, WorkerStatus.ALIVE);
                return;
            }
            System.out.println("Worker " + workerId + " status: " + status);
            failWorker(workerId, session, leaseExpired ? "chunk lease timeout" : "heartbeat timeout");
        }
    }

    private static void updateHeartbeat(Coordinator.WorkerSession session, String line) {
        synchronized (Coordinator.chunks) {
            if (Coordinator.workers.get(session.workerId) != session || session.closed.get()) return;
            String[] parts = line.split(" ");
            if (parts.length != 5) return;
            try {
                int cores = Integer.parseInt(parts[1]);
                long hashesPerSecond = Long.parseLong(parts[2]);
                long activeChunkId = Long.parseLong(parts[3]);
                long chunkProgress = Long.parseLong(parts[4]);
                if (cores < 1 || hashesPerSecond < 0 || activeChunkId < -1 || chunkProgress < 0) return;
                session.cores = cores;
                session.hashesPerSecond = hashesPerSecond;
                if (activeChunkId >= 0 && hashesPerSecond > 0) {
                    session.lastMeasuredHashesPerSecond = hashesPerSecond;
                }
                if (activeChunkId >= 0) {
                    if (session.progressChunkId != activeChunkId || chunkProgress > session.lastReportedProgress) {
                        session.progressChunkId = activeChunkId;
                        session.lastReportedProgress = chunkProgress;
                        session.lastProgressMillis = System.currentTimeMillis();
                    }
                    session.activeChunkId = activeChunkId;
                    session.chunkProgress = chunkProgress;
                } else if (session.activeChunkId < 0) {
                    session.chunkProgress = chunkProgress;
                }
                session.lastHeartbeatMillis = System.currentTimeMillis();
                Coordinator.heartbeatMonitor.heartbeat(session.workerId);
            } catch (NumberFormatException ignored) {
            }
        }
    }

    private static void handleAbortAck(Coordinator.WorkerSession session, String line) {
        String[] parts = line.split(" ");
        if (parts.length != 3 || Coordinator.abortBroadcastNanos == 0) return;
        long localElapsedMs;
        try { localElapsedMs = Long.parseLong(parts[2]); }
        catch (NumberFormatException e) { return; }
        long coordinatorElapsedMs = java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(
                System.nanoTime() - Coordinator.abortBroadcastNanos);
        if (!Coordinator.acknowledgeAbort(session)) return;
        String acknowledgement = "ABORT_ACK from " + session.workerId + ": local stop " + localElapsedMs
                + " ms; coordinator measured " + coordinatorElapsedMs + " ms from broadcast";
        Coordinator.recordEvent(acknowledgement);
        System.out.println(acknowledgement);
    }

    private static void failWorker(String workerId, Coordinator.WorkerSession expected, String reason) {
        int recovered;
        synchronized (Coordinator.chunks) {
            // Serialize removal with nextChunk's liveness check and assignment.
            if (!Coordinator.workers.remove(workerId, expected)) return;
            Coordinator.heartbeatMonitor.remove(workerId);
            expected.close();
            recovered = Coordinator.found.get() || Coordinator.exhausted.get()
                    ? 0 : Coordinator.recoveryManager.recoverWorker(workerId);
        }
        if (Coordinator.found.get() || Coordinator.exhausted.get()) return;
        long detectedAt = System.currentTimeMillis();
        Coordinator.recordEvent("Worker " + workerId + " failed (" + reason + ") at "
                + java.time.Instant.ofEpochMilli(detectedAt) + "; address=" + expected.socket.getRemoteSocketAddress()
                + "; lastHeartbeatAt=" + java.time.Instant.ofEpochMilli(expected.lastHeartbeatMillis)
                + "; heartbeatAgeMs=" + Math.max(0, detectedAt - expected.lastHeartbeatMillis)
                + "; recovered " + recovered + " chunk(s)");
        System.out.println("Worker " + workerId + " " + reason + ". Recovered chunks: " + recovered);
    }

    private static void broadcast(String message) {
        for (Coordinator.WorkerSession session : Coordinator.workers.values()) session.send(message);
    }
}

package coordinator;

import coordinator.service.ChunkRecoveryManager;
import coordinator.service.ResultVerifier;
import fault_tolerance.FailureDetector;
import fault_tolerance.HeartbeatMonitor;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.io.PrintWriter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** Shared coordinator state and chunk scheduling. Network handling lives in CoordinatorProtocol. */
public class Coordinator {
    static final long CHUNK_SIZE = Long.getLong("search.chunk.max", 500000L);
    static final long MIN_CHUNK_SIZE = Long.getLong("search.chunk.min", 1000L);
    static final long TARGET_CHUNK_MILLIS = Long.getLong("search.chunk.targetMillis", 2000L);
    static final long CHUNK_LEASE_TIMEOUT_MILLIS = Long.getLong("search.chunk.leaseTimeoutMillis", 15000L);

    public static class Chunk {
        public long id, from, to;
        public boolean assigned = false, done = false, recovered = false;
        public String ownerWorkerId;
        public long generation = 0;
        public long lastAssignedSize = 0;
        public String recoveredFromWorkerId;
        public long recoveryStartedMillis;
    }

    static class WorkerSession {
        final String workerId;
        final Socket socket;
        final PrintWriter out;
        final AtomicBoolean closed = new AtomicBoolean(false);
        volatile int cores = 0;
        volatile long hashesPerSecond = 0;
        volatile long lastMeasuredHashesPerSecond = 0;
        volatile long lastHeartbeatMillis = System.currentTimeMillis();
        volatile long activeChunkId = -1;
        volatile long chunkProgress = 0;
        volatile long activeChunkSize = 0;
        volatile long progressChunkId = -1;
        volatile long lastReportedProgress = 0;
        volatile long lastProgressMillis = System.currentTimeMillis();
        volatile String environment = "not reported";

        WorkerSession(String workerId, Socket socket, PrintWriter out) {
            this.workerId = workerId;
            this.socket = socket;
            this.out = out;
        }

        synchronized void send(String message) {
            if (!closed.get()) out.println(message);
        }

        void close() {
            if (!closed.compareAndSet(false, true)) return;
            try { socket.close(); } catch (IOException ignored) {}
        }
    }

    static final List<Chunk> chunks = Collections.synchronizedList(new ArrayList<>());
    static final Map<String, WorkerSession> workers = new ConcurrentHashMap<>();
    static final Map<String, WorkerSession> workerHistory = new ConcurrentHashMap<>();
    static final Map<String, WorkerSession> awaitingAbortAcks = new ConcurrentHashMap<>();
    static final List<String> events = new CopyOnWriteArrayList<>();
    static final HeartbeatMonitor heartbeatMonitor = new HeartbeatMonitor();
    static final ChunkRecoveryManager recoveryManager = new ChunkRecoveryManager(chunks);
    static final AtomicBoolean found = new AtomicBoolean(false);
    static final AtomicBoolean exhausted = new AtomicBoolean(false);
    static volatile String foundPlaintext;
    static volatile ServerSocket serverSocket;
    static volatile DashboardServer dashboardServer;
    static volatile RunRecorder reportRecorder;
    static final List<Long> observedChunkSizes = Collections.synchronizedList(new ArrayList<>());
    static FailureDetector failureDetector;
    static ResultVerifier resultVerifier;
    static String configuredCharset;
    static int configuredLength;
    static String configuredHash;
    static volatile int coordinatorPort = 50000;
    static volatile int dashboardPort = 50001;
    static volatile long abortBroadcastNanos;
    static volatile long searchFinishedNanos;
    static volatile CountDownLatch abortAckLatch = new CountDownLatch(0);

    public static void main(String[] args) throws Exception {
        CoordinatorRuntime.run(args);
    }

    public static void recordEvent(String message) {
        events.add(java.time.Instant.now() + " " + message);
        if (events.size() > 300) events.remove(0);
        RunRecorder recorder = reportRecorder;
        if (recorder != null) recorder.recordEvent(message);
    }

    static Chunk nextChunk(WorkerSession session) {
        synchronized (chunks) {
            if (workers.get(session.workerId) != session || session.closed.get()) return null;
            long requestedSize = recommendedChunkSize(session);
            for (int i = 0; i < chunks.size(); i++) {
                Chunk chunk = chunks.get(i);
                if (chunk.assigned || chunk.done) continue;
                long availableSize = chunk.to - chunk.from;
                if (availableSize > requestedSize) {
                    Chunk remainder = new Chunk();
                    remainder.id = chunks.size();
                    remainder.from = chunk.from + requestedSize;
                    remainder.to = chunk.to;
                    remainder.recovered = chunk.recovered;
                    remainder.recoveredFromWorkerId = chunk.recoveredFromWorkerId;
                    remainder.recoveryStartedMillis = chunk.recoveryStartedMillis;
                    chunk.to = remainder.from;
                    chunks.add(remainder);
                }
                chunk.assigned = true;
                chunk.recovered = false;
                chunk.ownerWorkerId = session.workerId;
                chunk.generation++;
                return chunk;
            }
        }
        return null;
    }

    private static long recommendedChunkSize(WorkerSession worker) {
        if (worker == null || worker.lastMeasuredHashesPerSecond <= 0) return MIN_CHUNK_SIZE;
        long targetSize = (long) (worker.lastMeasuredHashesPerSecond * (TARGET_CHUNK_MILLIS / 1000.0));
        return Math.max(MIN_CHUNK_SIZE, Math.min(CHUNK_SIZE, targetSize));
    }

    static boolean chunkLeaseExpired(String workerId) {
        WorkerSession worker = workers.get(workerId);
        return worker != null && worker.activeChunkId >= 0
                && System.currentTimeMillis() - worker.lastProgressMillis >= CHUNK_LEASE_TIMEOUT_MILLIS;
    }

    static void prepareAbortAcknowledgements(List<WorkerSession> sessions) {
        awaitingAbortAcks.clear();
        sessions.forEach(session -> awaitingAbortAcks.put(session.workerId, session));
        abortAckLatch = new CountDownLatch(sessions.size());
    }

    static boolean acknowledgeAbort(WorkerSession session) {
        if (!awaitingAbortAcks.remove(session.workerId, session)) return false;
        abortAckLatch.countDown();
        return true;
    }

    static void awaitAbortAcknowledgements() {
        CountDownLatch latch = abortAckLatch;
        try {
            latch.await(900, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        new ConcurrentHashMap<>(awaitingAbortAcks).forEach((workerId, session) -> {
            if (!awaitingAbortAcks.remove(workerId, session)) return;
            recordEvent("ABORT_ACK_TIMEOUT from " + workerId + " at " + session.socket.getRemoteSocketAddress());
            System.err.println("No ABORT_ACK received from " + workerId + " before the 900 ms deadline.");
        });
        awaitingAbortAcks.clear();
    }

    static boolean allChunksDone() {
        synchronized (chunks) {
            for (Chunk chunk : chunks) if (!chunk.done) return false;
            return true;
        }
    }

    static void closeServer() {
        try { if (serverSocket != null) serverSocket.close(); } catch (IOException ignored) {}
    }
}

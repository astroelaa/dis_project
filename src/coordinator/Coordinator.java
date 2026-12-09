package coordinator;

import coordinator.service.ChunkRecoveryManager;
import coordinator.service.ResultVerifier;
import fault_tolerance.FailureDetector;
import fault_tolerance.HeartbeatMonitor;
import fault_tolerance.WorkerStatus;

import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

public class Coordinator {
    static final long CHUNK_SIZE = 500000;

    public static class Chunk {
        public long id, from, to;
        public boolean assigned = false, done = false;
        public String ownerWorkerId;
        public long generation = 0;
    }

    static class WorkerSession {
        final String workerId;
        final Socket socket;
        final PrintWriter out;
        final AtomicBoolean closed = new AtomicBoolean(false);
        volatile int cores = 0;
        volatile long hashesPerSecond = 0;
        volatile long lastHeartbeatMillis = System.currentTimeMillis();
        volatile long activeChunkId = -1;
        volatile long chunkProgress = 0;

        WorkerSession(String workerId, Socket socket, PrintWriter out) {
            this.workerId = workerId;
            this.socket = socket;
            this.out = out;
        }

        synchronized void send(String message) {
            if (!closed.get()) out.println(message);
        }

        void close() {
            if (closed.compareAndSet(false, true)) {
                try { socket.close(); } catch (IOException ignored) {}
            }
        }
    }

    static final List<Chunk> chunks = Collections.synchronizedList(new ArrayList<>());
    static final Map<String, WorkerSession> workers = new ConcurrentHashMap<>();
    static final HeartbeatMonitor heartbeatMonitor = new HeartbeatMonitor();
    static final ChunkRecoveryManager recoveryManager = new ChunkRecoveryManager(chunks);
    static final AtomicBoolean found = new AtomicBoolean(false);
    static final AtomicBoolean exhausted = new AtomicBoolean(false);
    static volatile String foundPlaintext;
    static volatile ServerSocket serverSocket;
    static volatile DashboardServer dashboardServer;
    static FailureDetector failureDetector;
    static ResultVerifier resultVerifier;
    static String configuredCharset;
    static int configuredLength;
    static String configuredHash;

    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.out.println("Usage: java -cp out coordinator.Coordinator <TARGET_HASH> [CHARSET] [LENGTH] [PORT] [DASHBOARD_PORT]");
            return;
        }

        String targetHash = args[0];
        String charset = args.length > 1 ? args[1] : "abcdefghijklmnopqrstuvwxyz0123456789";
        int length = args.length > 2 ? Integer.parseInt(args[2]) : 5;
        int port = args.length > 3 ? Integer.parseInt(args[3]) : 50000;
        int dashboardPort = args.length > 4 ? Integer.parseInt(args[4]) : 50001;
        if (charset.isEmpty()) throw new IllegalArgumentException("CHARSET cannot be empty");
        if (length <= 0) throw new IllegalArgumentException("LENGTH must be greater than zero");
        if (targetHash == null || targetHash.trim().length() != 64) {
            throw new IllegalArgumentException("TARGET_HASH must be a 64-character SHA-256 hex string");
        }
        if (!targetHash.matches("(?i)[0-9a-f]{64}")) {
            throw new IllegalArgumentException("TARGET_HASH must contain only hexadecimal characters");
        }
        resultVerifier = new ResultVerifier(targetHash);
        configuredCharset = charset;
        configuredLength = length;
        configuredHash = targetHash.toLowerCase(Locale.ROOT);

        long total = 1;
        for (int i = 0; i < length; i++) {
            if (total > Long.MAX_VALUE / charset.length()) {
                throw new IllegalArgumentException("Keyspace is too large for this implementation");
            }
            total *= charset.length();
        }

        long id = 0;
        for (long start = 0; start < total;) {
            Chunk c = new Chunk();
            c.id = id++;
            c.from = start;
            c.to = total - start < CHUNK_SIZE ? total : start + CHUNK_SIZE;
            chunks.add(c);
            start = c.to;
        }

        dashboardServer = new DashboardServer(dashboardPort);
        dashboardServer.start();
        System.out.println("Dashboard available at http://localhost:" + dashboardPort);

        failureDetector = new FailureDetector(
                heartbeatMonitor,
                () -> new ArrayList<>(workers.keySet()),
                Coordinator::onWorkerStatusChanged
        );
        failureDetector.start();

        serverSocket = new ServerSocket(port);
        System.out.println("Coordinator listening on " + port + " total=" + total + " chunks=" + chunks.size());

        try {
            while (!found.get() && !exhausted.get()) {
                Socket socket = serverSocket.accept();
                Thread thread = new Thread(() -> handleWorker(socket));
                thread.setName("worker-handler-" + socket.getRemoteSocketAddress());
                thread.start();
            }
        } catch (SocketException e) {
            if (!found.get() && !exhausted.get()) throw e;
        } finally {
            failureDetector.close();
            if (dashboardServer != null) dashboardServer.close();
            for (WorkerSession session : workers.values()) session.close();
        }

        if (found.get()) System.out.println("FOUND: " + foundPlaintext);
        else System.out.println("NOT FOUND - keyspace exhausted");
    }

    static void handleWorker(Socket socket) {
        WorkerSession session = null;
        try {
            BufferedReader in = new BufferedReader(new InputStreamReader(
                    socket.getInputStream(), StandardCharsets.UTF_8));
            PrintWriter out = new PrintWriter(socket.getOutputStream(), true, StandardCharsets.UTF_8);

            String hello = in.readLine();
            if (hello == null || !hello.startsWith("HELLO ")) return;
            String[] helloParts = hello.split(" ");
            String workerId = helloParts.length >= 2 ? helloParts[1].trim() : "";
            if (workerId.isEmpty()) return;

            if (helloParts.length != 6 || !workerConfigurationMatches(helloParts)) {
                out.println("ERROR SEARCH_CONFIGURATION_MISMATCH");
                return;
            }

            session = new WorkerSession(workerId, socket, out);
            if (helloParts.length >= 3) {
                try { session.cores = Integer.parseInt(helloParts[2]); }
                catch (NumberFormatException ignored) { session.cores = 0; }
            }
            WorkerSession existing = workers.putIfAbsent(workerId, session);
            if (existing != null) {
                session.send("ERROR DUPLICATE_WORKER_ID");
                return;
            }
            heartbeatMonitor.register(workerId);
            System.out.println("Connected: " + workerId + " from " + socket.getRemoteSocketAddress());

            String line;
            while ((line = in.readLine()) != null) {
                if (found.get() || exhausted.get()) break;

                String command = line.split(" ", 2)[0];
                switch (command) {
                    case "HEARTBEAT" -> {
                        heartbeatMonitor.heartbeat(workerId);
                        updateWorkerHeartbeat(workerId, line);
                    }
                    case "READY" -> assignNextChunk(session);
                    case "RESULT" -> handleResult(workerId, line);
                    default -> { }
                }
            }
        } catch (IOException e) {
            // A socket failure is handled by the same worker cleanup path below.
        } catch (RuntimeException e) {
            System.err.println("Invalid message from worker: " + e.getMessage());
        } finally {
            if (session != null) failWorker(session.workerId, session, "disconnected");
            else try { socket.close(); } catch (IOException ignored) {}
        }
    }

    private static void assignNextChunk(WorkerSession session) {
        Chunk chunk = nextChunk(session.workerId);
        if (chunk == null) {
            session.send("DONE");
            return;
        }

        session.send("TASK " + chunk.id + " " + chunk.generation + " " + chunk.from + " " + chunk.to);
        System.out.println("Assigned chunk " + chunk.id + " (generation " + chunk.generation
                + ") to " + session.workerId);
    }

    private static boolean workerConfigurationMatches(String[] helloParts) {
        try {
            int length = Integer.parseInt(helloParts[3]);
            String hash = helloParts[4].toLowerCase(Locale.ROOT);
            String charset = new String(Base64.getDecoder().decode(helloParts[5]), java.nio.charset.StandardCharsets.UTF_8);
            return length == configuredLength && hash.equals(configuredHash) && charset.equals(configuredCharset);
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    static Chunk nextChunk(String workerId) {
        synchronized (chunks) {
            for (Chunk c : chunks) {
                if (!c.assigned && !c.done) {
                    c.assigned = true;
                    c.ownerWorkerId = workerId;
                    c.generation++;
                    return c;
                }
            }
        }
        return null;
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
        if (resultType.equals("FOUND") && !resultVerifier.verify(parts[4])) {
            System.out.println("Ignored invalid password result from " + workerId);
            return;
        }

        Chunk chunk = null;
        synchronized (chunks) {
            for (Chunk c : chunks) {
                if (c.id == chunkId) { chunk = c; break; }
            }
            if (chunk == null || !chunk.assigned || chunk.done
                    || !workerId.equals(chunk.ownerWorkerId)
                    || chunk.generation != generation) {
                System.out.println("Ignored stale/invalid result from " + workerId + " for chunk " + chunkId);
                return;
            }
            chunk.done = true;
            chunk.assigned = false;
            chunk.ownerWorkerId = null;
        }

        if (resultType.equals("FOUND")) {
            foundPlaintext = parts[4];
            found.set(true);
            broadcast("ABORT");
            closeServer();
            return;
        }
        if (allChunksDone()) {
            exhausted.set(true);
            broadcast("NOTFOUND");
            closeServer();
        }
    }

    static boolean allChunksDone() {
        synchronized (chunks) {
            for (Chunk c : chunks) if (!c.done) return false;
            return true;
        }
    }

    static void onWorkerStatusChanged(String workerId, WorkerStatus status) {
        System.out.println("Worker " + workerId + " status: " + status);
        if (status == WorkerStatus.FAILED) {
            WorkerSession session = workers.get(workerId);
            if (session != null) failWorker(workerId, session, "heartbeat timeout");
        }
    }

    static void updateWorkerHeartbeat(String workerId, String line) {
        WorkerSession session = workers.get(workerId);
        if (session == null) return;

        String[] parts = line.split(" ");
        if (parts.length != 5) return;
        try {
            session.cores = Integer.parseInt(parts[1]);
            session.hashesPerSecond = Long.parseLong(parts[2]);
            session.activeChunkId = Long.parseLong(parts[3]);
            session.chunkProgress = Long.parseLong(parts[4]);
            session.lastHeartbeatMillis = System.currentTimeMillis();
        } catch (NumberFormatException ignored) {
        }
    }

    static void failWorker(String workerId, WorkerSession expected, String reason) {
        if (!workers.remove(workerId, expected)) return;
        heartbeatMonitor.remove(workerId);
        expected.close();
        if (found.get() || exhausted.get()) return;
        int recovered = recoveryManager.recoverWorker(workerId);
        System.out.println("Worker " + workerId + " " + reason + ". Recovered chunks: " + recovered);
    }

    static void broadcast(String message) {
        for (WorkerSession session : workers.values()) session.send(message);
    }

    static void closeServer() {
        try { if (serverSocket != null) serverSocket.close(); } catch (IOException ignored) {}
    }
}

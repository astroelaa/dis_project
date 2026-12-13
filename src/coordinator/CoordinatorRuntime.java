package coordinator;

import coordinator.service.ResultVerifier;
import fault_tolerance.FailureDetector;

import java.net.ServerSocket;
import java.net.SocketException;
import java.util.ArrayList;
import java.util.Locale;

/** Parses launch settings and owns the coordinator's server lifecycle. */
final class CoordinatorRuntime {
    private CoordinatorRuntime() {}

    static void run(String[] args) throws Exception {
        if (args.length < 1) {
            System.out.println("Usage: java -cp out coordinator.Coordinator <TARGET_HASH> [CHARSET] [LENGTH] [PORT] [DASHBOARD_PORT]");
            return;
        }

        String targetHash = args[0];
        if (Coordinator.MIN_CHUNK_SIZE < 1 || Coordinator.CHUNK_SIZE < Coordinator.MIN_CHUNK_SIZE
                || Coordinator.TARGET_CHUNK_MILLIS < 1 || Coordinator.CHUNK_LEASE_TIMEOUT_MILLIS < 1) {
            throw new IllegalArgumentException("Chunk settings require 1 <= search.chunk.min <= search.chunk.max, search.chunk.targetMillis >= 1, and search.chunk.leaseTimeoutMillis >= 1");
        }
        String charset = args.length > 1 ? args[1] : "abcdefghijklmnopqrstuvwxyz0123456789";
        int length = args.length > 2 ? Integer.parseInt(args[2]) : 5;
        int port = args.length > 3 ? Integer.parseInt(args[3]) : 50000;
        int dashboardPort = args.length > 4 ? Integer.parseInt(args[4]) : 50001;
        Coordinator.coordinatorPort = port;
        Coordinator.dashboardPort = dashboardPort;
        if (charset.isEmpty()) throw new IllegalArgumentException("CHARSET cannot be empty");
        if (length <= 0) throw new IllegalArgumentException("LENGTH must be greater than zero");
        if (targetHash == null || targetHash.trim().length() != 64) {
            throw new IllegalArgumentException("TARGET_HASH must be a 64-character SHA-256 hex string");
        }
        if (!targetHash.matches("(?i)[0-9a-f]{64}")) {
            throw new IllegalArgumentException("TARGET_HASH must contain only hexadecimal characters");
        }
        Coordinator.resultVerifier = new ResultVerifier(targetHash);
        Coordinator.configuredCharset = charset;
        Coordinator.configuredLength = length;
        Coordinator.configuredHash = targetHash.toLowerCase(Locale.ROOT);

        long total = keyspaceSize(charset.length(), length);
        initializeChunks(total);
        startDashboard(dashboardPort);
        startFailureDetector();
        installShutdownHook();
        listen(port, total);
    }

    private static long keyspaceSize(int alphabetSize, int length) {
        long total = 1;
        for (int i = 0; i < length; i++) {
            if (total > Long.MAX_VALUE / alphabetSize) {
                throw new IllegalArgumentException("Keyspace is too large for this implementation");
            }
            total *= alphabetSize;
        }
        return total;
    }

    private static void initializeChunks(long total) {
        long id = 0;
        for (long start = 0; start < total;) {
            Coordinator.Chunk chunk = new Coordinator.Chunk();
            chunk.id = id++;
            chunk.from = start;
            chunk.to = total - start < Coordinator.CHUNK_SIZE ? total : start + Coordinator.CHUNK_SIZE;
            Coordinator.chunks.add(chunk);
            start = chunk.to;
        }
    }

    private static void startDashboard(int port) throws Exception {
        Coordinator.dashboardServer = new DashboardServer(port);
        Coordinator.dashboardServer.start();
        Coordinator.reportRecorder = new RunRecorder(Coordinator.dashboardServer);
        System.out.println("Dashboard available at http://localhost:" + port);
    }

    private static void startFailureDetector() {
        Coordinator.failureDetector = new FailureDetector(
                Coordinator.heartbeatMonitor,
                () -> new ArrayList<>(Coordinator.workers.keySet()),
                Coordinator::chunkLeaseExpired,
                CoordinatorProtocol::onWorkerStatusChanged
        );
        Coordinator.failureDetector.start();
    }

    private static void installShutdownHook() {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            Coordinator.closeServer();
            Coordinator.failureDetector.close();
            if (Coordinator.reportRecorder != null) Coordinator.reportRecorder.close();
            if (Coordinator.dashboardServer != null) Coordinator.dashboardServer.close();
            for (Coordinator.WorkerSession session : Coordinator.workers.values()) session.close();
        }, "coordinator-shutdown"));
    }

    private static void listen(int port, long total) throws Exception {
        Coordinator.serverSocket = new ServerSocket(port);
        System.out.println("Coordinator listening on " + port + " total=" + total
                + " chunks=" + Coordinator.chunks.size());
        try {
            while (!Coordinator.found.get() && !Coordinator.exhausted.get()) {
                var socket = Coordinator.serverSocket.accept();
                Thread thread = new Thread(() -> CoordinatorProtocol.handleWorker(socket));
                thread.setName("worker-handler-" + socket.getRemoteSocketAddress());
                thread.start();
            }
        } catch (SocketException e) {
            if (!Coordinator.found.get() && !Coordinator.exhausted.get()) throw e;
        } finally {
            if (Coordinator.found.get() || Coordinator.exhausted.get()) printResult();
            Coordinator.failureDetector.close();
            if (Coordinator.found.get() || Coordinator.exhausted.get()) {
                if (Coordinator.found.get()) Coordinator.awaitAbortAcknowledgements();
                closeWorkerSessions();
                keepCompletedDashboardOpen();
            }
            if (Coordinator.reportRecorder != null) Coordinator.reportRecorder.close();
            if (Coordinator.dashboardServer != null) Coordinator.dashboardServer.close();
            closeWorkerSessions();
        }
    }

    private static void closeWorkerSessions() {
        for (Coordinator.WorkerSession session : Coordinator.workers.values()) session.close();
    }

    private static void keepCompletedDashboardOpen() {
        int seconds = Math.max(0, Integer.getInteger("dashboard.finishedGraceSeconds", 5));
        if (seconds == 0) return;
        System.out.println("Search finished. Dashboard stays available for " + seconds
                + " seconds for screenshots and evidence; press Ctrl+C to close sooner.");
        try {
            Thread.sleep(seconds * 1000L);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void printResult() {
        if (Coordinator.found.get()) System.out.println("FOUND: " + Coordinator.foundPlaintext);
        else System.out.println("NOT FOUND - keyspace exhausted");
        if (Coordinator.reportRecorder == null) return;
        System.out.printf(Locale.ROOT, "Search elapsed: %.3f seconds%n", Coordinator.reportRecorder.elapsedSeconds());
        System.out.println("Peak connected worker processes: " + Coordinator.reportRecorder.maxObservedWorkers());
        System.out.println("Peak reported worker threads: " + Coordinator.reportRecorder.maxObservedWorkerThreads());
    }
}

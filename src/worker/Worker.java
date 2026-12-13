package worker;

import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

public class Worker {
    static volatile boolean globalCancelled = false;
    static volatile boolean notFound = false;
    static final long HEARTBEAT_INTERVAL_MS = 1000;
    static volatile long abortReceivedAtNanos = 0;
    static volatile double currentHashesPerSecond = 0;
    static volatile long activeChunkId = -1;
    static volatile long activeSearchStartedNanos = 0;
    static final AtomicLong activeChunkProgress = new AtomicLong();
    static final AtomicBoolean abortAckSent = new AtomicBoolean(false);
    static volatile int threadLimit = Runtime.getRuntime().availableProcessors();
    static volatile boolean disableHeartbeat;

    public static void main(String[] args) throws Exception {
        if (args.length != 6) {
            System.out.println(
                    "Usage: java -cp out worker.Worker <HOST> <PORT> <NAME> <CHARSET> <LENGTH> <TARGET_HASH>"
            );
            return;
        }

        String host = args[0];
        int port = Integer.parseInt(args[1]);
        String name = args[2];
        String charset = args[3];
        int length = Integer.parseInt(args[4]);
        String targetHash = args[5];

        if (name.isBlank() || name.contains(" ") || charset.isEmpty() || length < 1
                || !targetHash.matches("(?i)[0-9a-f]{64}")) {
            throw new IllegalArgumentException("Use a non-empty charset, positive length, and 64-character SHA-256 hash");
        }

        globalCancelled = false;
        notFound = false;
        abortAckSent.set(false);

        try (Socket socket = new Socket(host, port)) {
        BufferedReader in = new BufferedReader(new InputStreamReader(
                socket.getInputStream(), StandardCharsets.UTF_8));
        PrintWriter out = new PrintWriter(socket.getOutputStream(), true, StandardCharsets.UTF_8);
        Object outputLock = new Object();
        int workerThreads = Integer.getInteger("worker.threads", Runtime.getRuntime().availableProcessors());
        if (workerThreads < 1) throw new IllegalArgumentException("worker.threads must be at least 1");
        threadLimit = workerThreads;
        String encodedCharset = Base64.getEncoder().encodeToString(charset.getBytes(StandardCharsets.UTF_8));
        Runtime runtime = Runtime.getRuntime();
        String hostName = System.getenv().getOrDefault("HOSTNAME", System.getenv().getOrDefault("COMPUTERNAME", "unknown"));
        String environment = "host=" + hostName + "|" + System.getProperty("os.name") + "|" + System.getProperty("os.version")
                + "|" + System.getProperty("os.arch") + "|jvmProcessors=" + runtime.availableProcessors()
                + "|maxMemoryBytes=" + runtime.maxMemory();
        String encodedEnvironment = Base64.getEncoder().encodeToString(environment.getBytes(StandardCharsets.UTF_8));
        send(out, outputLock, "HELLO " + name + " " + workerThreads + " "
                + length + " " + targetHash + " " + encodedCharset + " " + encodedEnvironment);
        final String workerName = name;

        ScheduledExecutorService heartbeatScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "worker-heartbeat-" + workerName);
            t.setDaemon(true);
            return t;
        });
        disableHeartbeat = Boolean.getBoolean("worker.disableHeartbeat");

        if (disableHeartbeat) {
            System.out.println("TEST MODE: Heartbeat disabled, TCP connection remains open.");
        }

        heartbeatScheduler.scheduleAtFixedRate(
                () -> {
                    if (!disableHeartbeat) {
                        long started = activeSearchStartedNanos;
                        if (started != 0) {
                            currentHashesPerSecond = activeChunkProgress.get() * 1_000_000_000.0
                                    / Math.max(1, System.nanoTime() - started);
                        }
                        send(out, outputLock,
                                "HEARTBEAT " + workerThreads + " "
                                        + Math.round(currentHashesPerSecond) + " "
                                        + activeChunkId + " " + activeChunkProgress.get());
                    }
                },
                0, HEARTBEAT_INTERVAL_MS, TimeUnit.MILLISECONDS
        );

        BlockingQueue<String> incoming = new LinkedBlockingQueue<>();
        Thread reader = new Thread(() -> {
            try {
                String line;
                while ((line = in.readLine()) != null) {
                    if (line.equals("ABORT")) {
                        abortReceivedAtNanos = System.nanoTime();
                        globalCancelled = true;
                        System.out.println("ABORT received from Coordinator.");
                    } else if (line.equals("NOTFOUND")) {
                        globalCancelled = true;
                        notFound = true;
                    } else if (line.startsWith("ERROR ")) {
                        System.err.println("Coordinator rejected this worker: " + line);
                        globalCancelled = true;
                    }
                    incoming.put(line);
                }
            } catch (Exception ignored) {
            } finally {
                globalCancelled = true;
                incoming.offer("ABORT");
            }
        });
        reader.setDaemon(true);
        reader.start();

        try {
            searchLoop:
            while (!globalCancelled) {
                send(out, outputLock, "READY");
                String msg = incoming.take();
                String command = msg.split(" ", 2)[0];

                switch (command) {
                    case "ABORT", "NOTFOUND" -> { break searchLoop; }
                    case "DONE" -> incoming.poll(2, TimeUnit.SECONDS);
                    case "ERROR" -> { break searchLoop; }
                    case "TASK" -> {
                        if (handleTask(msg, out, outputLock, workerName, length, charset, targetHash)) {
                            break searchLoop;
                        }
                    }
                    default -> { }
                }
            }
        } finally {
            if (abortReceivedAtNanos != 0) {
                long elapsedMs =
                        TimeUnit.NANOSECONDS.toMillis(
                                System.nanoTime() - abortReceivedAtNanos
                        );

                System.out.println("Global cancellation completed in "
                        + elapsedMs + " ms");
                sendAbortAck(out, outputLock, workerName, elapsedMs);
            }
            heartbeatScheduler.shutdownNow();
            try { socket.close(); } catch (IOException ignored) {}
        }

        if (notFound) System.out.println("Search exhausted - NOT FOUND");
        }
    }

    static void send(PrintWriter out, Object lock, String message) {
        synchronized (lock) {
            out.println(message);
        }
    }

    private static void sendAbortAck(PrintWriter out, Object outputLock, String workerName, long elapsedMs) {
        if (abortAckSent.compareAndSet(false, true)) {
            send(out, outputLock, "ABORT_ACK " + workerName + " " + elapsedMs);
        }
    }

    private static boolean handleTask(String message, PrintWriter out, Object outputLock,
                                      String workerName, int length, String charset,
                                      String targetHash) throws Exception {
        String[] parts = message.split(" ");
        if (parts.length != 5) return false;

        long id = Long.parseLong(parts[1]);
        long generation = Long.parseLong(parts[2]);
        long from = Long.parseLong(parts[3]);
        long to = Long.parseLong(parts[4]);
        activeChunkId = id;
        activeChunkProgress.set(0);
        activeSearchStartedNanos = System.nanoTime();
        String found;
        try {
            found = searchRange(from, to, length, charset, targetHash);
        } finally {
            long elapsedNanos = Math.max(1, System.nanoTime() - activeSearchStartedNanos);
            currentHashesPerSecond = activeChunkProgress.get() * 1_000_000_000.0 / elapsedNanos;
            if (!disableHeartbeat) {
                send(out, outputLock, "HEARTBEAT " + threadLimit + " "
                        + Math.round(currentHashesPerSecond) + " "
                        + activeChunkId + " " + activeChunkProgress.get());
            }
            activeSearchStartedNanos = 0;
            activeChunkId = -1;
            currentHashesPerSecond = 0;
        }

        if (found != null) {
            send(out, outputLock, "RESULT " + id + " " + generation + " FOUND " + found);
            sendAbortAck(out, outputLock, workerName, 0);
            System.out.println("FOUND PASSWORD: " + found);
            return true;
        }
        if (!globalCancelled) {
            send(out, outputLock, "RESULT " + id + " " + generation + " NOTFOUND");
        }
        return false;
    }

    static String searchRange(long from, long to, int length, String charset, String targetHash) throws Exception {
        long range = to - from;
        if (range <= 0) return null;
        int threads = (int) Math.min(threadLimit, range);
        long base = range / threads;
        long extra = range % threads;

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        AtomicReference<String> result = new AtomicReference<>();
        AtomicBoolean localFound = new AtomicBoolean(false);
        AtomicReference<Exception> failure = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(threads);
        long start = from;

        for (int t = 0; t < threads; t++) {
            long end = start + base + (t < extra ? 1 : 0);
            long taskStart = start;
            start = end;
            pool.submit(() -> {
                try {
                    MessageDigest md = MessageDigest.getInstance("SHA-256");
                    for (long i = taskStart; i < end; i++) {
                        if ((i & 0xFF) == 0 && (localFound.get() || globalCancelled)) break;
                        String candidate = Util.indexToString(i, length, charset);
                        activeChunkProgress.incrementAndGet();
                        if (Util.sha256Hex(md, candidate).equalsIgnoreCase(targetHash)) {
                            result.set(candidate);
                            localFound.set(true);
                            break;
                        }
                    }
                } catch (Exception ignored) {
                    failure.compareAndSet(null, ignored);
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await();
        pool.shutdown();
        if (failure.get() != null) {
            throw new IllegalStateException("A search thread failed", failure.get());
        }
        return result.get();
    }
}

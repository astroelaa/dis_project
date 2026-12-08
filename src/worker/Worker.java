package worker;

import java.io.*;
import java.net.*;
import java.security.MessageDigest;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

public class Worker {
    static volatile boolean globalCancelled = false;
    static volatile boolean notFound = false;
    static final long HEARTBEAT_INTERVAL_MS = 1000;
    static volatile long abortReceivedAtNanos = 0;
    public static void main(String[] args) throws Exception {
        String host = args[0];
        int port = Integer.parseInt(args[1]);
        String name = "worker1";
        String charset = "abcdefghijklmnopqrstuvwxyz0123456789";
        int length = 5;
        String targetHash;

        if (args.length == 3) {
            targetHash = args[2];
        } else if (args.length == 4) {
            name = args[2];
            targetHash = args[3];
        } else {
            name = args[2];
            charset = args[3];
            length = Integer.parseInt(args[4]);
            targetHash = args[5];
        }

        globalCancelled = false;
        notFound = false;

        Socket socket = new Socket(host, port);
        BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
        PrintWriter out = new PrintWriter(socket.getOutputStream(), true);
        Object outputLock = new Object();
        send(out, outputLock, "HELLO " + name);
        final String workerName = name;

        ScheduledExecutorService heartbeatScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "worker-heartbeat-" + workerName);
            t.setDaemon(true);
            return t;
        });
        boolean disableHeartbeat =
                Boolean.getBoolean("worker.disableHeartbeat");

        if (disableHeartbeat) {
            System.out.println("TEST MODE: Heartbeat disabled, TCP connection remains open.");
        }

        heartbeatScheduler.scheduleAtFixedRate(
                () -> {
                    if (!disableHeartbeat) {
                        send(out, outputLock, "HEARTBEAT");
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
            while (!globalCancelled) {
                send(out, outputLock, "READY");
                String msg = incoming.take();

                if (msg.equals("ABORT")) break;
                if (msg.equals("NOTFOUND")) break;
                if (msg.equals("DONE")) {
                    Thread.sleep(2000);
                    continue;
                }
                if (msg.startsWith("ERROR ")) {
                    System.err.println("Coordinator rejected this worker: " + msg);
                    break;
                }

                String[] parts = msg.split(" ");
                if (parts.length != 5 || !parts[0].equals("TASK")) continue;

                long id = Long.parseLong(parts[1]);
                long generation = Long.parseLong(parts[2]);
                long from = Long.parseLong(parts[3]);
                long to = Long.parseLong(parts[4]);

                String found = searchRange(from, to, length, charset, targetHash);

                if (found != null) {
                    send(out, outputLock, "RESULT " + id + " " + generation + " FOUND " + found);
                    System.out.println("FOUND PASSWORD: " + found);
                    break;
                } else if (!globalCancelled) {
                    send(out, outputLock, "RESULT " + id + " " + generation + " NOTFOUND");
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
            }
            heartbeatScheduler.shutdownNow();
            try { socket.close(); } catch (IOException ignored) {}
        }

        if (notFound) System.out.println("Search exhausted - NOT FOUND");
    }

    static void send(PrintWriter out, Object lock, String message) {
        synchronized (lock) {
            out.println(message);
        }
    }

    static String searchRange(long from, long to, int length, String charset, String targetHash) throws Exception {
        int threads = Runtime.getRuntime().availableProcessors();
        long range = to - from;
        long chunk = Math.max(1, range / threads);

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        AtomicReference<String> result = new AtomicReference<>();
        AtomicBoolean localFound = new AtomicBoolean(false);
        CountDownLatch latch = new CountDownLatch(threads);

        for (int t = 0; t < threads; t++) {
            long start = from + t * chunk;
            long end = (t == threads - 1) ? to : Math.min(to, start + chunk);
            pool.submit(() -> {
                try {
                    MessageDigest md = MessageDigest.getInstance("SHA-256");
                    for (long i = start; i < end; i++) {
                        if ((i & 0xFFF) == 0 && (localFound.get() || globalCancelled)) break;
                        String candidate = Util.indexToString(i, length, charset);
                        if (Util.sha256Hex(md, candidate).equals(targetHash)) {
                            result.set(candidate);
                            localFound.set(true);
                            break;
                        }
                    }
                } catch (Exception ignored) {
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await();
        pool.shutdown();
        return result.get();
    }
}

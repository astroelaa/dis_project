package worker;

import java.io.*;
import java.net.*;
import java.security.MessageDigest;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;


public class Worker {
    static volatile boolean globalCancelled = false;
    static volatile boolean notFound = false;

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

        Socket socket = new Socket(host, port);
        BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
        PrintWriter out = new PrintWriter(socket.getOutputStream(), true);
        out.println("HELLO " + name);

        BlockingQueue<String> incoming = new LinkedBlockingQueue<>();
        Thread reader = new Thread(() -> {
            try {
                String line;
                while ((line = in.readLine()) != null) {
                    if (line.equals("ABORT")) {
                        globalCancelled = true;
                    } else if (line.equals("NOTFOUND")) {
                        globalCancelled = true;
                        notFound = true;
                    }
                    incoming.put(line);
                }
            } catch (Exception e) {
            } finally {
                globalCancelled = true;
                incoming.offer("ABORT");
            }
        });
        reader.setDaemon(true);
        reader.start();

        while (!globalCancelled) {
            out.println("READY");
            String msg = incoming.take();

            if (msg.equals("ABORT")) break;
            if (msg.equals("DONE")) {
                Thread.sleep(2000);
                continue;
            }

            String[] parts = msg.split(" ");
            if (!parts[0].equals("TASK")) continue;

            long id = Long.parseLong(parts[1]);
            long from = Long.parseLong(parts[2]);
            long to = Long.parseLong(parts[3]);

            String found = searchRange(from, to, length, charset, targetHash);

            if (found != null) {
                out.println("RESULT " + id + " FOUND " + found);
                System.out.println("FOUND PASSWORD: " + found);
                break;
            } else if (!globalCancelled) {
                out.println("RESULT " + id + " NOTFOUND");
            }
        }

        if (notFound) System.out.println("Search exhausted - NOT FOUND");
        socket.close();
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
                } catch (Exception e) {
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

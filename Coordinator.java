import java.io.*;
import java.net.*;
import java.util.*;

public class Coordinator {
    static final long CHUNK_SIZE = 500000;
    static final long LEASE_MS = 20000;

    static class Chunk {
        long id, from, to;
        boolean assigned = false, done = false;
        long assignedAt = 0;
    }

    static final List<Chunk> chunks = Collections.synchronizedList(new ArrayList<>());
    static final List<PrintWriter> workers = Collections.synchronizedList(new ArrayList<>());
    static volatile boolean found = false;
    static volatile boolean exhausted = false;
    static volatile String foundPlaintext = null;
    static ServerSocket serverSocket;

    public static void main(String[] args) throws Exception {
        String targetHash = args[0];
        String charset = args.length > 1 ? args[1] : "abcdefghijklmnopqrstuvwxyz0123456789";
        int length = args.length > 2 ? Integer.parseInt(args[2]) : 5;
        int port = args.length > 3 ? Integer.parseInt(args[3]) : 50000;

        long total = 1;
        for (int i = 0; i < length; i++) total *= charset.length();

        long id = 0;
        for (long start = 0; start < total; start += CHUNK_SIZE) {
            Chunk c = new Chunk();
            c.id = id++;
            c.from = start;
            c.to = Math.min(total, start + CHUNK_SIZE);
            chunks.add(c);
        }

        Thread leaseWatcher = new Thread(() -> {
            while (!found && !exhausted) {
                try { Thread.sleep(5000); } catch (Exception e) {}
                long now = System.currentTimeMillis();
                synchronized (chunks) {
                    for (Chunk c : chunks) {
                        if (c.assigned && !c.done && now - c.assignedAt > LEASE_MS) {
                            c.assigned = false;
                        }
                    }
                }
            }
        });
        leaseWatcher.setDaemon(true);
        leaseWatcher.start();

        serverSocket = new ServerSocket(port);
        System.out.println("Coordinator listening on " + port + " total=" + total + " chunks=" + chunks.size());

        while (true) {
            Socket socket;
            try {
                socket = serverSocket.accept();
            } catch (IOException e) {
                break;
            }
            Socket finalSocket = socket;
            new Thread(() -> handleWorker(finalSocket)).start();
        }

        if (found) System.out.println("FOUND: " + foundPlaintext);
        else System.out.println("NOT FOUND - keyspace exhausted");
        Thread.sleep(500);
        System.exit(0);
    }

    static void handleWorker(Socket socket) {
        PrintWriter out = null;
        try {
            BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
            out = new PrintWriter(socket.getOutputStream(), true);
            workers.add(out);

            String hello = in.readLine();
            System.out.println("Connected: " + hello);

            String line;
            while ((line = in.readLine()) != null) {
                if (found) {
                    out.println("ABORT");
                    break;
                }
                if (exhausted) {
                    out.println("NOTFOUND");
                    break;
                }
                if (line.equals("READY")) {
                    Chunk c = nextChunk();
                    if (c == null) {
                        out.println("DONE");
                        continue;
                    }
                    out.println("TASK " + c.id + " " + c.from + " " + c.to);
                } else if (line.startsWith("RESULT")) {
                    String[] parts = line.split(" ", 4);
                    long cid = Long.parseLong(parts[1]);
                    markDone(cid);
                    if (parts[2].equals("FOUND")) {
                        foundPlaintext = parts[3];
                        found = true;
                        broadcast("ABORT");
                        closeServer();
                        break;
                    } else if (allChunksDone()) {
                        exhausted = true;
                        broadcast("NOTFOUND");
                        closeServer();
                        break;
                    }
                }
            }
        } catch (Exception e) {
        } finally {
            if (out != null) workers.remove(out);
            try { socket.close(); } catch (Exception e) {}
        }
    }

    static synchronized Chunk nextChunk() {
        for (Chunk c : chunks) {
            if (!c.assigned && !c.done) {
                c.assigned = true;
                c.assignedAt = System.currentTimeMillis();
                return c;
            }
        }
        return null;
    }

    static void markDone(long id) {
        synchronized (chunks) {
            for (Chunk c : chunks) {
                if (c.id == id) { c.done = true; break; }
            }
        }
    }

    static synchronized boolean allChunksDone() {
        for (Chunk c : chunks) if (!c.done) return false;
        return true;
    }

    static void broadcast(String msg) {
        synchronized (workers) {
            for (PrintWriter w : workers) w.println(msg);
        }
    }

    static void closeServer() {
        try { serverSocket.close(); } catch (Exception e) {}
    }
}

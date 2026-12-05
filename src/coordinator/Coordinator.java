
package coordinator;

import coordinator.model.Chunk;
import coordinator.model.WorkerSession;
import coordinator.service.ChunkManager;
import coordinator.service.ResultVerifier;
import coordinator.service.WorkerRegistry;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

public class Coordinator {

    private final int port;

    private final ChunkManager chunkManager;
    private final WorkerRegistry workerRegistry;
    private final ResultVerifier resultVerifier;

    private final ExecutorService workerPool =
            Executors.newCachedThreadPool();

    private final AtomicBoolean found =
            new AtomicBoolean(false);

    private volatile String foundPassword;

    private ServerSocket serverSocket;

    public Coordinator(
            String targetHash,
            String charset,
            int passwordLength,
            int port,
            long chunkSize
    ) {

        this.port = port;

        long totalKeyspace = calculateKeyspace(
                charset,
                passwordLength
        );

        this.chunkManager =
                new ChunkManager(totalKeyspace, chunkSize);

        this.workerRegistry =
                new WorkerRegistry();

        this.resultVerifier =
                new ResultVerifier(targetHash);
    }

    private long calculateKeyspace(
            String charset,
            int passwordLength
    ) {

        if (charset == null || charset.isEmpty()) {
            throw new IllegalArgumentException(
                    "Charset cannot be empty"
            );
        }

        if (passwordLength <= 0) {
            throw new IllegalArgumentException(
                    "Password length must be positive"
            );
        }

        long total = 1;

        for (int i = 0; i < passwordLength; i++) {
            total = Math.multiplyExact(
                    total,
                    charset.length()
            );
        }

        return total;
    }

    // Start Coordinator Server
    public void start() {

        try {

            serverSocket = new ServerSocket(port);

            System.out.println(
                    "Coordinator started on port " + port
            );

            System.out.println(
                    "Waiting for workers..."
            );

            while (!found.get()) {

                Socket socket = serverSocket.accept();

                workerPool.submit(
                        () -> handleWorker(socket)
                );
            }

        } catch (IOException e) {

            if (!found.get()) {
                System.out.println(
                        "Server error: " + e.getMessage()
                );
            }

        } catch (ArithmeticException e) {

            System.out.println(
                    "Keyspace is too large for long"
            );

        } finally {

            workerPool.shutdown();
        }
    }

    // Handle one connected worker
    private void handleWorker(Socket socket) {

        WorkerSession session = null;

        try {

            BufferedReader reader =
                    new BufferedReader(
                            new InputStreamReader(
                                    socket.getInputStream()
                            )
                    );

            PrintWriter writer =
                    new PrintWriter(
                            socket.getOutputStream(),
                            true
                    );

            // First message must be HELLO
            String hello = reader.readLine();

            if (hello == null || !hello.startsWith("HELLO ")) {
                socket.close();
                return;
            }

            String workerId =
                    hello.substring("HELLO ".length()).trim();

            if (workerId.isEmpty()) {
                socket.close();
                return;
            }

            session = new WorkerSession(
                    workerId,
                    socket,
                    reader,
                    writer
            );

            // Register worker
            if (!workerRegistry.registerWorker(session)) {

                session.sendMessage("DUPLICATE");
                session.close();

                System.out.println(
                        "Duplicate worker: " + workerId
                );

                return;
            }

            System.out.println(
                    "Worker connected: " + workerId
            );

            workerRegistry.printWorkers();

            String message;

            while (
                    !found.get()
                            && session.isConnected()
                            && (message = reader.readLine()) != null
            ) {

                handleMessage(session, message);
            }

        } catch (IOException e) {

            System.out.println(
                    "Worker connection error"
            );

        } finally {

            if (session != null) {

                workerRegistry.removeWorker(
                        session.getWorkerId()
                );

                System.out.println(
                        "Worker disconnected: "
                                + session.getWorkerId()
                );
            } else {

                try {
                    socket.close();
                } catch (IOException ignored) {
                }
            }
        }
    }

    // Handle messages received from worker
    private void handleMessage(
            WorkerSession worker,
            String message
    ) {

        if (message.equals("READY")) {

            assignTask(worker);

        } else if (message.startsWith("RESULT ")) {

            handleResult(worker, message);

        }
    }

    // Assign next available chunk
    private void assignTask(WorkerSession worker) {

        if (found.get()) {
            worker.sendMessage("ABORT");
            return;
        }

        Chunk chunk = chunkManager.assignNextChunk(
                worker.getWorkerId()
        );

        if (chunk != null) {

            String taskMessage =
                    "TASK "
                            + chunk.getId() + " "
                            + chunk.getFrom() + " "
                            + chunk.getTo();

            worker.sendMessage(taskMessage);

            System.out.println(
                    "Assigned " + chunk
                            + " to " + worker.getWorkerId()
            );

            return;
        }

        ChunkManager.WorkState state =
                chunkManager.getWorkState();

        if (state == ChunkManager.WorkState.EXHAUSTED) {

            if (chunkManager.areAllChunksCompleted()) {
                broadcast("NOTFOUND");
            } else {
                worker.sendMessage("DONE");
            }

        } else {

            // Other workers are still processing chunks
            worker.sendMessage("DONE");
        }
    }

    // Process worker result
    private void handleResult(
            WorkerSession worker,
            String message
    ) {

        String[] parts = message.split(" ", 4);

        if (parts.length < 3) {
            return;
        }

        try {

            long chunkId = Long.parseLong(parts[1]);

            if (!chunkManager.ownsChunk(
                    chunkId,
                    worker.getWorkerId()
            )) {
                System.out.println(
                        "Rejected result from "
                                + worker.getWorkerId()
                );
                return;
            }

            if (parts[2].equals("FOUND")) {

                if (parts.length < 4) {
                    return;
                }

                String password = parts[3];

                if (resultVerifier.verify(password)) {

                    if (chunkManager.completeChunk(
                            chunkId,
                            worker.getWorkerId()
                    )) {

                        foundPassword = password;
                        found.set(true);

                        System.out.println(
                                "\n========== PASSWORD FOUND =========="
                        );

                        System.out.println(
                                "Password: " + foundPassword
                        );

                        System.out.println(
                                "===================================="
                        );

                        broadcast("ABORT");
                    }

                } else {

                    System.out.println(
                            "Worker sent an invalid password!"
                    );
                }

            } else if (parts[2].equals("NOTFOUND")) {

                chunkManager.completeChunk(
                        chunkId,
                        worker.getWorkerId()
                );

                System.out.println(
                        "Chunk " + chunkId + " completed"
                );

                if (chunkManager.areAllChunksCompleted()) {

                    System.out.println(
                            "All chunks completed. Password not found."
                    );

                    broadcast("NOTFOUND");
                }
            }

        } catch (NumberFormatException e) {

            System.out.println(
                    "Invalid chunk ID received"
            );
        }
    }

    // Send a message to all connected workers
    private void broadcast(String message) {

        System.out.println(
                "Broadcasting: " + message
        );

        for (WorkerSession worker :
                workerRegistry.getAllWorkers()) {

            worker.sendMessage(message);
        }
    }

    public static void main(String[] args) {

        if (args.length != 5) {

            System.out.println(
                    "Usage: Coordinator "
                            + "<targetHash> <charset> "
                            + "<passwordLength> <port> <chunkSize>"
            );

            return;
        }

        try {

            String targetHash = args[0];
            String charset = args[1];

            int passwordLength =
                    Integer.parseInt(args[2]);

            int port =
                    Integer.parseInt(args[3]);

            long chunkSize =
                    Long.parseLong(args[4]);

            Coordinator coordinator =
                    new Coordinator(
                            targetHash,
                            charset,
                            passwordLength,
                            port,
                            chunkSize
                    );

            coordinator.start();

        } catch (Exception e) {

            System.out.println(
                    "Coordinator failed: " + e.getMessage()
            );
        }
    }
}

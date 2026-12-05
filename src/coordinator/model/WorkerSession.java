
package coordinator.model;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.PrintWriter;
import java.net.Socket;

public class WorkerSession {

    private final String workerId;
    private final Socket socket;
    private final BufferedReader reader;
    private final PrintWriter writer;

    private volatile boolean connected = true;

    public WorkerSession(
            String workerId,
            Socket socket,
            BufferedReader reader,
            PrintWriter writer
    ) {
        this.workerId = workerId;
        this.socket = socket;
        this.reader = reader;
        this.writer = writer;
    }

    public String getWorkerId() {
        return workerId;
    }

    public Socket getSocket() {
        return socket;
    }

    public BufferedReader getReader() {
        return reader;
    }

    public boolean isConnected() {
        return connected && !socket.isClosed();
    }

    public synchronized void sendMessage(String message) {

        if (!isConnected()) {
            return;
        }

        writer.println(message);

        if (writer.checkError()) {
            connected = false;
        }
    }

    public void close() {

        connected = false;

        try {
            socket.close();
        } catch (IOException e) {
            System.out.println(
                    "Error closing worker " + workerId
            );
        }
    }

    @Override
    public String toString() {
        return "WorkerSession{" +
                "workerId='" + workerId + '\'' +
                ", connected=" + isConnected() +
                '}';
    }
}

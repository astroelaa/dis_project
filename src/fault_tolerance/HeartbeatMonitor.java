package fault_tolerance;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

public class HeartbeatMonitor {
    private static class WorkerHeartbeat {
        volatile long lastHeartbeat;
        volatile WorkerStatus status;

        WorkerHeartbeat() {
            lastHeartbeat = System.currentTimeMillis();
            status = WorkerStatus.ALIVE;
        }
    }

    private final ConcurrentMap<String, WorkerHeartbeat> workers = new ConcurrentHashMap<>();

    public void register(String workerId) {
        workers.put(workerId, new WorkerHeartbeat());
    }

    public void heartbeat(String workerId) {
        WorkerHeartbeat heartbeat = workers.get(workerId);
        if (heartbeat != null) {
            heartbeat.lastHeartbeat = System.currentTimeMillis();
        }
    }

    public long elapsedMillis(String workerId) {
        WorkerHeartbeat heartbeat = workers.get(workerId);
        return heartbeat == null ? Long.MAX_VALUE : System.currentTimeMillis() - heartbeat.lastHeartbeat;
    }

    public WorkerStatus getStatus(String workerId) {
        WorkerHeartbeat heartbeat = workers.get(workerId);
        return heartbeat == null ? WorkerStatus.FAILED : heartbeat.status;
    }

    public void setStatus(String workerId, WorkerStatus status) {
        WorkerHeartbeat heartbeat = workers.get(workerId);
        if (heartbeat != null) heartbeat.status = status;
    }

    public void remove(String workerId) {
        workers.remove(workerId);
    }
}

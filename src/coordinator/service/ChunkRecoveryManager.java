package coordinator.service;

import coordinator.Coordinator;

import java.util.List;

public class ChunkRecoveryManager {
    private final List<Coordinator.Chunk> chunks;

    public ChunkRecoveryManager(List<Coordinator.Chunk> chunks) {
        this.chunks = chunks;
    }

    public int recoverWorker(String workerId) {
        int recovered = 0;
        synchronized (chunks) {
            for (Coordinator.Chunk chunk : chunks) {
                if (chunk.assigned && !chunk.done
                        && workerId.equals(chunk.ownerWorkerId)) {
                    chunk.assigned = false;
                    chunk.recovered = true;
                    chunk.recoveredFromWorkerId = workerId;
                    chunk.recoveryStartedMillis = System.currentTimeMillis();
                    chunk.ownerWorkerId = null;
                    recovered++;
                    Coordinator.recordEvent("Recovered chunk " + chunk.id + " from failed worker " + workerId
                            + "; originalGeneration=" + chunk.generation + "; nextGeneration=" + (chunk.generation + 1));
                    System.out.println("Recovered chunk " + chunk.id
                            + " from failed worker " + workerId);
                }
            }
        }
        return recovered;
    }
}

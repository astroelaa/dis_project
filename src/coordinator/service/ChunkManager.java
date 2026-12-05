
package coordinator.service;

import coordinator.model.Chunk;

import java.util.*;

public class ChunkManager {

    public enum ChunkStatus {
        PENDING,
        ASSIGNED,
        COMPLETED
    }

    public enum WorkState {
        AVAILABLE,
        WAIT,
        EXHAUSTED
    }

    private static class ChunkTask {

        private final Chunk chunk;
        private ChunkStatus status;
        private String assignedWorkerId;

        public ChunkTask(Chunk chunk) {
            this.chunk = chunk;
            this.status = ChunkStatus.PENDING;
            this.assignedWorkerId = null;
        }
    }

    private final Queue<ChunkTask> pendingChunks =
            new ArrayDeque<>();

    private final Map<Long, ChunkTask> allChunks =
            new LinkedHashMap<>();

    public ChunkManager(long totalKeyspace, long chunkSize) {

        if (totalKeyspace <= 0) {
            throw new IllegalArgumentException(
                    "Total keyspace must be greater than zero"
            );
        }

        if (chunkSize <= 0) {
            throw new IllegalArgumentException(
                    "Chunk size must be greater than zero"
            );
        }

        generateChunks(totalKeyspace, chunkSize);
    }

    private void generateChunks(long totalKeyspace, long chunkSize) {

        long chunkId = 0;

        for (long start = 0; start < totalKeyspace; ) {

            long end = Math.min(
                    totalKeyspace,
                    start + Math.min(chunkSize, totalKeyspace - start)
            );

            Chunk chunk = new Chunk(chunkId++, start, end);

            ChunkTask task = new ChunkTask(chunk);

            pendingChunks.offer(task);

            allChunks.put(chunk.getId(), task);

            start = end;
        }

        System.out.println("Chunks generated: " + allChunks.size());
    }

    public synchronized Chunk assignNextChunk(String workerId) {

        ChunkTask task = pendingChunks.poll();

        if (task == null) {
            return null;
        }

        task.status = ChunkStatus.ASSIGNED;
        task.assignedWorkerId = workerId;

        return task.chunk;
    }

    public synchronized boolean ownsChunk(
            long chunkId,
            String workerId
    ) {

        ChunkTask task = allChunks.get(chunkId);

        if (task == null) {
            return false;
        }

        return task.status == ChunkStatus.ASSIGNED
                && workerId.equals(task.assignedWorkerId);
    }

    public synchronized boolean completeChunk(
            long chunkId,
            String workerId
    ) {

        if (!ownsChunk(chunkId, workerId)) {
            return false;
        }

        ChunkTask task = allChunks.get(chunkId);

        task.status = ChunkStatus.COMPLETED;
        task.assignedWorkerId = null;

        return true;
    }

    public synchronized int reassignWorkerChunks(String workerId) {

        int reassignedCount = 0;

        for (ChunkTask task : allChunks.values()) {

            if (task.status == ChunkStatus.ASSIGNED
                    && workerId.equals(task.assignedWorkerId)) {

                task.status = ChunkStatus.PENDING;
                task.assignedWorkerId = null;

                pendingChunks.offer(task);

                reassignedCount++;
            }
        }

        return reassignedCount;
    }

    public synchronized WorkState getWorkState() {

        if (!pendingChunks.isEmpty()) {
            return WorkState.AVAILABLE;
        }

        for (ChunkTask task : allChunks.values()) {

            if (task.status == ChunkStatus.ASSIGNED) {
                return WorkState.WAIT;
            }
        }

        return WorkState.EXHAUSTED;
    }

    public synchronized boolean areAllChunksCompleted() {

        for (ChunkTask task : allChunks.values()) {

            if (task.status != ChunkStatus.COMPLETED) {
                return false;
            }
        }

        return true;
    }

    public synchronized int getPendingCount() {
        return pendingChunks.size();
    }

    public synchronized int getAssignedCount() {

        int count = 0;

        for (ChunkTask task : allChunks.values()) {

            if (task.status == ChunkStatus.ASSIGNED) {
                count++;
            }
        }

        return count;
    }

    public synchronized int getCompletedCount() {

        int count = 0;

        for (ChunkTask task : allChunks.values()) {

            if (task.status == ChunkStatus.COMPLETED) {
                count++;
            }
        }

        return count;
    }

    public synchronized int getTotalCount() {
        return allChunks.size();
    }

    public synchronized void printStatus() {

        System.out.println("========== CHUNK STATUS ==========");

        System.out.println("Total     : " + getTotalCount());
        System.out.println("Pending   : " + getPendingCount());
        System.out.println("Assigned  : " + getAssignedCount());
        System.out.println("Completed : " + getCompletedCount());

        System.out.println("==================================");
    }
}

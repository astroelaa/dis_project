package fault_tolerance;

import java.util.function.Supplier;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

public class FailureDetector implements AutoCloseable {
    public static final long SUSPECTED_AFTER_MS = 3_000;
    public static final long FAILED_AFTER_MS = 6_000;

    private final fault_tolerance.HeartbeatMonitor monitor;
    private final Supplier<Iterable<String>> workerIds;
    private final Predicate<String> leaseExpired;
    private final FailureListener listener;
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "failure-detector");
        t.setDaemon(true);
        return t;
    });

    public interface FailureListener {
        void onStatusChanged(String workerId, WorkerStatus status);
    }

    public FailureDetector(HeartbeatMonitor monitor, Supplier<Iterable<String>> workerIds,
                           Predicate<String> leaseExpired,
                           FailureListener listener) {
        this.monitor = monitor;
        this.workerIds = workerIds;
        this.leaseExpired = leaseExpired;
        this.listener = listener;
    }

    public void start() {
        scheduler.scheduleAtFixedRate(this::checkWorkers, 500, 500, TimeUnit.MILLISECONDS);
    }

    private void checkWorkers() {
        for (String workerId : workerIds.get()) evaluate(workerId);
    }

    private void evaluate(String workerId) {
        long elapsed = monitor.elapsedMillis(workerId);
        WorkerStatus current = monitor.getStatus(workerId);
        WorkerStatus next = statusFor(elapsed, leaseExpired.test(workerId));
        if (next != current) {
            monitor.setStatus(workerId, next);
            listener.onStatusChanged(workerId, next);
        }
    }

    private WorkerStatus statusFor(long elapsedMillis, boolean leaseExpired) {
        if (elapsedMillis >= FAILED_AFTER_MS || leaseExpired) return WorkerStatus.FAILED;
        if (elapsedMillis >= SUSPECTED_AFTER_MS) return WorkerStatus.SUSPECTED;
        return WorkerStatus.ALIVE;
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
    }
}

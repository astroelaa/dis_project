
package coordinator.service;

import coordinator.model.WorkerSession;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class WorkerRegistry {

    private final Map<String, WorkerSession> workers =
            new ConcurrentHashMap<>();


    public boolean registerWorker(WorkerSession worker) {

        if (worker == null || !worker.isConnected()) {
            return false;
        }

        String workerId = worker.getWorkerId();

        if (workerId == null || workerId.trim().isEmpty()) {
            return false;
        }

        WorkerSession existing =
                workers.putIfAbsent(workerId, worker);

        return existing == null;
    }


    public WorkerSession getWorker(String workerId) {
        return workers.get(workerId);
    }


    public void removeWorker(String workerId) {

        WorkerSession worker = workers.remove(workerId);

        if (worker != null) {
            worker.close();
        }
    }


    public Collection<WorkerSession> getAllWorkers() {

        return new ArrayList<>(workers.values());
    }


    public int getWorkersCount() {
        return workers.size();
    }


    public boolean containsWorker(String workerId) {
        return workers.containsKey(workerId);
    }


    public void printWorkers() {

        System.out.println("========== WORKERS ==========");

        for (WorkerSession worker : workers.values()) {

            System.out.println(
                    "Worker ID: " + worker.getWorkerId()
                            + " | Connected: " + worker.isConnected()
            );
        }

        System.out.println("=============================");
    }
}

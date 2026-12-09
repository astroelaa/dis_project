package coordinator;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

public class DashboardServer implements AutoCloseable {
    private final HttpServer server;

    public DashboardServer(int port) throws IOException {
        server = HttpServer.create(new InetSocketAddress(port), 0);
        server.createContext("/", this::handleIndex);
        server.createContext("/api/status", this::handleStatus);
    }

    public void start() {
        server.start();
    }

    private void handleIndex(HttpExchange exchange) throws IOException {
        String html = """
<!doctype html>
<html>
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Hash Cracker Cluster Dashboard</title>
  <style>
    :root { color-scheme: dark; font-family: system-ui, sans-serif; }
    body { margin: 0; background: #0b1020; color: #e8edf7; }
    main { max-width: 1100px; margin: auto; padding: 24px; }
    h1 { margin-bottom: 8px; } .muted { color: #9aa8c7; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit,minmax(210px,1fr)); gap: 12px; }
    .card { background: #151d35; border: 1px solid #263457; border-radius: 10px; padding: 16px; }
    .metric { font-size: 28px; font-weight: 700; }
    table { width: 100%; border-collapse: collapse; background: #151d35; }
    th, td { padding: 10px; border-bottom: 1px solid #263457; text-align: left; }
    .alive { color: #55d68b; } .suspected { color: #ffc857; } .failed { color: #ff6577; }
    progress { width: 100%; height: 18px; }
  </style>
</head>
<body><main>
  <h1>Parallel & Distributed Hash Cracker</h1>
  <p id="state" class="muted">Connecting...</p>
  <div class="grid">
    <div class="card"><div class="muted">Status</div><div id="status" class="metric">-</div></div>
    <div class="card"><div class="muted">Workers</div><div id="workers" class="metric">0</div></div>
    <div class="card"><div class="muted">Aggregate throughput</div><div id="throughput" class="metric">0 H/s</div></div>
    <div class="card"><div class="muted">Keyspace searched</div><div id="percent" class="metric">0%</div></div>
  </div>
  <div class="card" style="margin-top:12px">
    <progress id="progress" max="100" value="0"></progress>
  </div>
  <div class="card" style="margin-top:12px;overflow-x:auto">
    <table><thead><tr><th>Worker</th><th>Address</th><th>Health</th><th>Cores</th><th>Throughput</th><th>Heartbeat</th></tr></thead>
    <tbody id="rows"></tbody></table>
  </div>
</main>
<script>
async function refresh(){
  try {
    const r=await fetch('/api/status');
    const s=await r.json();
    document.getElementById('status').textContent=s.status;
    document.getElementById('workers').textContent=s.workers.length;
    document.getElementById('throughput').textContent=s.aggregateHashesPerSecond.toLocaleString()+ ' H/s';
    document.getElementById('percent').textContent=s.percentComplete.toFixed(2)+'%';
    document.getElementById('progress').value=s.percentComplete;
    document.getElementById('state').textContent=s.found ? 'Found: '+s.foundPlaintext : s.status;
    document.getElementById('rows').innerHTML=s.workers.map(w =>
      '<tr><td>'+w.name+'</td><td>'+w.address+'</td><td class="'+w.health.toLowerCase()+'">'+w.health+'</td>'+
      '<td>'+w.cores+'</td><td>'+w.hashesPerSecond.toLocaleString()+' H/s</td><td>'+w.lastHeartbeatMs+' ms ago</td></tr>'
    ).join('');
  } catch(e) { document.getElementById('state').textContent='Dashboard API unavailable'; }
}
setInterval(refresh,1000); refresh();
</script>
</body></html>
""";
        sendText(exchange, "text/html; charset=utf-8", html);
    }

    private void handleStatus(HttpExchange exchange) throws IOException {
        StringBuilder json = new StringBuilder();
        json.append('{');
        json.append("\"status\":\"").append(stateName()).append("\",");
        json.append("\"found\":").append(Coordinator.found.get()).append(',');
        json.append("\"exhausted\":").append(Coordinator.exhausted.get()).append(',');
        json.append("\"foundPlaintext\":\"").append(jsonEscape(Coordinator.foundPlaintext)).append("\",");
        json.append("\"aggregateHashesPerSecond\":").append(aggregateThroughput()).append(',');
        json.append("\"percentComplete\":").append(percentComplete()).append(',');
        json.append("\"workers\":[");

        List<String> rows = new ArrayList<>();
        synchronized (Coordinator.workers) {
            for (Coordinator.WorkerSession worker : Coordinator.workers.values()) {
                String health = Coordinator.heartbeatMonitor.getStatus(worker.workerId).name();
                long heartbeatAge = Math.max(0,
                        System.currentTimeMillis() - worker.lastHeartbeatMillis);
                rows.add("{"
                        + "\"name\":\"" + jsonEscape(worker.workerId) + "\","
                        + "\"address\":\"" + jsonEscape(worker.socket.getRemoteSocketAddress().toString()) + "\","
                        + "\"health\":\"" + health + "\","
                        + "\"cores\":" + worker.cores + ","
                        + "\"hashesPerSecond\":" + worker.hashesPerSecond + ","
                        + "\"lastHeartbeatMs\":" + heartbeatAge
                        + "}");
            }
        }
        json.append(String.join(",", rows)).append("]}");
        sendText(exchange, "application/json; charset=utf-8", json.toString());
    }

    private String stateName() {
        if (Coordinator.found.get()) return "FOUND";
        if (Coordinator.exhausted.get()) return "EXHAUSTED";
        return "RUNNING";
    }

    private long aggregateThroughput() {
        long total = 0;
        for (Coordinator.WorkerSession worker : Coordinator.workers.values()) {
            total += worker.hashesPerSecond;
        }
        return total;
    }

    private double percentComplete() {
        if (Coordinator.chunks.isEmpty()) return 100.0;
        long total = 0;
        long searched = 0;
        synchronized (Coordinator.chunks) {
            for (Coordinator.Chunk chunk : Coordinator.chunks) {
                long chunkSize = chunk.to - chunk.from;
                total += chunkSize;
                if (chunk.done) {
                    searched += chunkSize;
                    continue;
                }
                if (chunk.ownerWorkerId == null) continue;
                Coordinator.WorkerSession worker = Coordinator.workers.get(chunk.ownerWorkerId);
                if (worker != null && worker.activeChunkId == chunk.id) {
                    searched += Math.min(chunkSize, Math.max(0, worker.chunkProgress));
                }
            }
        }
        return total == 0 ? 100.0 : searched * 100.0 / total;
    }

    private static String jsonEscape(String value) {
        if (value == null) return "";
        return value.replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\n", "\\n")
                .replace("\r", "\\r");
    }

    private static void sendText(HttpExchange exchange, String contentType, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", contentType);
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        exchange.sendResponseHeaders(200, bytes.length);
        try (OutputStream output = exchange.getResponseBody()) {
            output.write(bytes);
        }
    }

    @Override
    public void close() {
        server.stop(0);
    }
}

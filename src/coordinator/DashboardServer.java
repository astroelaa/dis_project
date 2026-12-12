package coordinator;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.InputStream;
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
        server.createContext("/api/report/export", this::handleReportExport);
        server.createContext("/api/report/note", this::handleReportNote);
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
    * { box-sizing: border-box; }
    body { margin: 0; background: #0b1020; color: #e8edf7; font-size: 13px; }
    main { max-width: 1700px; margin: auto; padding: 10px 14px; }
    h1 { font-size: 22px; margin: 0; } h2 { font-size: 15px; margin: 0 0 5px; }
    p { margin: 5px 0; } .muted { color: #9aa8c7; line-height: 1.25; }
    .grid { display: grid; grid-template-columns: repeat(6,minmax(0,1fr)); gap: 8px; margin: 7px 0; }
    .card { background: #151d35; border: 1px solid #263457; border-radius: 8px; padding: 9px; min-width: 0; }
    .metric { font-size: 21px; font-weight: 700; white-space: nowrap; }
    .dashboard-layout { display: grid; grid-template-columns: minmax(0,1.45fr) minmax(390px,0.95fr); gap: 9px; align-items: start; }
    #livePanel { display: grid; gap: 8px; min-width: 0; }
    #reportPanel { min-width: 0; margin: 0 !important; padding: 10px; }
    table { width: 100%; border-collapse: collapse; background: #151d35; }
    th, td { padding: 6px 7px; border-bottom: 1px solid #263457; text-align: left; }
    .alive { color: #55d68b; } .suspected { color: #ffc857; } .failed { color: #ff6577; }
    progress { width: 100%; height: 13px; vertical-align: middle; }
    input, select, textarea, button { font: inherit; padding: 6px; margin: 3px 3px 3px 0; }
    input, select, textarea { color: #e8edf7; background: #0b1020; border: 1px solid #425174; border-radius: 5px; }
    textarea { width: 100%; height: 48px; min-height: 42px; display: block; resize: vertical; font-size: 11px; line-height: 1.2; }
    #reportPanel label { display: block; font-size: 12px; font-weight: 600; margin-top: 4px; }
    #reportPanel label select, #reportPanel label input { width: 100%; margin: 3px 0; }
    #reportPanel button { cursor: pointer; border: 0; border-radius: 5px; background: #4265c5; color: white; font-size: 11px; }
    button:disabled { opacity: .5; cursor: default; }
    #events { margin: 0; white-space: pre-wrap; max-height: 72px; overflow: auto; font-size: 10px; line-height: 1.25; }
    #savedCount { font-size: 10px; }
    @media (max-width: 900px) { .grid { grid-template-columns: repeat(3,minmax(0,1fr)); } .dashboard-layout { grid-template-columns: 1fr; } }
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
    <div class="card"><div class="muted">Worker CPU threads</div><div id="totalCores" class="metric">0</div></div>
    <div class="card"><div class="muted">Chunks complete / total</div><div id="chunks" class="metric">0 / 0</div></div>
  </div>
  <div class="dashboard-layout">
  <div id="livePanel">
  <div class="card">
    <progress id="progress" max="100" value="0"></progress>
  </div>
  <div class="card" style="overflow-x:auto">
    <table><thead><tr><th>Worker</th><th>Address</th><th>Health</th><th>CPU threads</th><th>Environment reported by Java</th><th>Current chunk</th><th>Throughput</th><th>Heartbeat</th></tr></thead>
    <tbody id="rows"></tbody></table>
  </div>
  <div class="card"><h2>Coordinator events</h2><pre id="events"></pre></div>
  </div>
  <section id="reportPanel" class="card">
    <h2>Automatic report recorder</h2>
    <p class="muted">Recording starts with the coordinator and saves measurements on that PC every second. Tests are identified from the configured target, length, and alphabet. Unknown configurations remain Custom / Unclassified. Java metadata does not prove that workers are separate physical devices; add actual models and RAM below.</p>
    <p id="recordingInfo" class="muted">Connecting to recorder...</p>
    <label>Supplementary evidence: physical model, cores, RAM, OS, or terminal observations</label>
    <textarea id="notes" placeholder="Paste hardware details not available to Java and terminal evidence for recovery or cancellation."></textarea>
    <p><button onclick="saveNote()">Save evidence note</button><button onclick="downloadEvidence('md')">Markdown</button><button onclick="downloadEvidence('csv')">CSV samples</button><button onclick="downloadEvidence('jsonl')">Raw JSONL</button><button onclick="downloadEvidence('zip')">Evidence ZIP</button></p>
    <p id="saveMessage" class="muted"></p>
  </section>
  </div>
</main>
<script>
function escapeHtml(value){return String(value).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;').replaceAll('"','&quot;').replaceAll("'",'&#39;')}
function downloadEvidence(format){window.location='/api/report/export?format='+format}
async function saveNote(){const note=document.getElementById('notes').value.trim();if(!note)return;const response=await fetch('/api/report/note',{method:'POST',headers:{'Content-Type':'text/plain; charset=utf-8'},body:note});document.getElementById('saveMessage').textContent=response.ok?'Evidence note saved on coordinator.':'Could not save note.';if(response.ok)document.getElementById('notes').value=''}
async function refresh(){
  try {
    const r=await fetch('/api/status');
    if(!r.ok)throw new Error('API unavailable');
    const s=await r.json();

    document.getElementById('status').textContent=s.status;
    document.getElementById('workers').textContent=s.workers.length;
    document.getElementById('throughput').textContent=s.aggregateHashesPerSecond.toLocaleString()+ ' H/s';
    document.getElementById('percent').textContent=s.percentComplete.toFixed(2)+'%';
    document.getElementById('totalCores').textContent=s.totalCores;
    document.getElementById('chunks').textContent=s.completedChunks+' / '+s.chunkCount+' ('+s.activeChunks+' active)';
    document.getElementById('progress').value=s.percentComplete;
    document.getElementById('state').textContent=s.found ? 'Found: '+s.foundPlaintext : s.status;
    document.getElementById('rows').innerHTML=s.workers.map(w =>
      '<tr><td>'+escapeHtml(w.name)+'</td><td>'+escapeHtml(w.address)+'</td><td class="'+escapeHtml(w.health.toLowerCase())+'">'+escapeHtml(w.health)+'</td>'+
      '<td>'+w.cores+'</td><td>'+escapeHtml(w.environment)+'</td><td>'+w.activeChunkSize.toLocaleString()+'</td><td>'+w.hashesPerSecond.toLocaleString()+' H/s</td><td>'+w.lastHeartbeatMs+' ms ago</td></tr>'
    ).join('');
    document.getElementById('events').textContent=s.events.join('\\n');
    document.getElementById('recordingInfo').textContent='Recording ON · '+s.classification+(s.reportLabel?' · '+s.reportLabel:'')+' · run '+s.runId+' · target '+s.targetHash.slice(0,12)+'… · L='+s.length+' · alphabet='+s.charsetSize+' · saved on coordinator';
  } catch(e) { document.getElementById('state').textContent='Dashboard API unavailable'; }
}
setInterval(refresh,1000); refresh();
</script>
</body></html>
""";
        sendText(exchange, "text/html; charset=utf-8", html);
    }

    private void handleStatus(HttpExchange exchange) throws IOException {
        sendText(exchange, "application/json; charset=utf-8", statusJson());
    }

    String statusJson() {
        StringBuilder json = new StringBuilder();
        json.append('{');
        json.append("\"status\":\"").append(stateName()).append("\",");
        json.append("\"runId\":\"").append(Coordinator.reportRecorder == null ? "" : Coordinator.reportRecorder.runId()).append("\",");
        json.append("\"classification\":\"").append(jsonEscape(Coordinator.reportRecorder == null ? "Starting" : Coordinator.reportRecorder.classification())).append("\",");
        json.append("\"reportLabel\":\"").append(jsonEscape(Coordinator.reportRecorder == null ? "" : Coordinator.reportRecorder.label())).append("\",");
        json.append("\"targetHash\":\"").append(jsonEscape(Coordinator.configuredHash)).append("\",");
        json.append("\"charset\":\"").append(jsonEscape(Coordinator.configuredCharset)).append("\",");
        json.append("\"found\":").append(Coordinator.found.get()).append(',');
        json.append("\"exhausted\":").append(Coordinator.exhausted.get()).append(',');
        json.append("\"foundPlaintext\":\"").append(jsonEscape(Coordinator.foundPlaintext)).append("\",");
        json.append("\"aggregateHashesPerSecond\":").append(aggregateThroughput()).append(',');
        json.append("\"percentComplete\":").append(percentComplete()).append(',');
        json.append("\"length\":").append(Coordinator.configuredLength).append(',');
        json.append("\"charsetSize\":").append(Coordinator.configuredCharset.length()).append(',');
        json.append("\"chunkSize\":").append(Coordinator.CHUNK_SIZE).append(',');
        json.append("\"minChunkSize\":").append(Coordinator.MIN_CHUNK_SIZE).append(',');
        json.append("\"targetChunkMillis\":").append(Coordinator.TARGET_CHUNK_MILLIS).append(',');
        json.append("\"keyspaceSize\":").append(keyspaceSize()).append(',');
        json.append("\"chunkCount\":").append(Coordinator.chunks.size()).append(',');
        json.append("\"workerCount\":").append(Coordinator.workers.size()).append(',');
        json.append("\"totalCores\":").append(totalCores()).append(',');
        json.append("\"activeChunks\":").append(activeChunks()).append(',');
        json.append("\"completedChunks\":").append(completedChunks()).append(',');
        json.append("\"assignmentCount\":").append(assignmentCount()).append(',');
        json.append("\"observedMinChunkSize\":").append(observedChunkSize(true)).append(',');
        json.append("\"observedMaxChunkSize\":").append(observedChunkSize(false)).append(',');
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
                        + "\"environment\":\"" + jsonEscape(worker.environment) + "\","
                        + "\"hashesPerSecond\":" + worker.hashesPerSecond + ","
                        + "\"activeChunkSize\":" + worker.activeChunkSize + ","
                        + "\"lastHeartbeatMs\":" + heartbeatAge
                        + "}");
            }
        }
        json.append(String.join(",", rows)).append("],\"events\":[");
        List<String> events = new ArrayList<>();
        for (String event : Coordinator.events) events.add("\"" + jsonEscape(event) + "\"");
        json.append(String.join(",", events)).append("]}");
        return json.toString();
    }

    String recorderSnapshotJson() {
        String snapshot = statusJson();
        int events = snapshot.lastIndexOf(",\"events\":[");
        return events < 0 ? snapshot : snapshot.substring(0, events) + "}";
    }

    private long observedChunkSize(boolean minimum) {
        synchronized (Coordinator.observedChunkSizes) {
            if (Coordinator.observedChunkSizes.isEmpty()) return 0;
            long value = minimum ? Long.MAX_VALUE : 0;
            for (long size : Coordinator.observedChunkSizes) value = minimum ? Math.min(value, size) : Math.max(value, size);
            return value;
        }
    }

    private void handleReportExport(HttpExchange exchange) throws IOException {
        String query = exchange.getRequestURI().getQuery();
        String format = query == null ? "jsonl" : query.replace("format=", "");
        if (!List.of("jsonl", "csv", "md", "zip").contains(format)) {
            exchange.sendResponseHeaders(400, -1);
            exchange.close();
            return;
        }
        String type = switch (format) {
            case "csv" -> "text/csv; charset=utf-8";
            case "md" -> "text/markdown; charset=utf-8";
            case "zip" -> "application/zip";
            default -> "application/x-ndjson; charset=utf-8";
        };
        byte[] content = RunRecorder.export(format);
        exchange.getResponseHeaders().set("Content-Type", type);
        exchange.getResponseHeaders().set("Content-Disposition", "attachment; filename=distributed-search-evidence." + format);
        exchange.sendResponseHeaders(200, content.length);
        try (OutputStream output = exchange.getResponseBody()) { output.write(content); }
    }

    private void handleReportNote(HttpExchange exchange) throws IOException {
        if (!"POST".equals(exchange.getRequestMethod()) || Coordinator.reportRecorder == null) {
            exchange.sendResponseHeaders(405, -1);
            exchange.close();
            return;
        }
        try (InputStream input = exchange.getRequestBody()) {
            String note = new String(input.readNBytes(32769), StandardCharsets.UTF_8);
            if (note.length() > 32768) {
                exchange.sendResponseHeaders(413, -1);
                exchange.close();
                return;
            }
            Coordinator.reportRecorder.addNote(note);
        }
        sendText(exchange, "text/plain; charset=utf-8", "saved");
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

    long keyspaceSize() {
        synchronized (Coordinator.chunks) {
            if (Coordinator.chunks.isEmpty()) return 0;
            long maximum = 0;
            for (Coordinator.Chunk chunk : Coordinator.chunks) maximum = Math.max(maximum, chunk.to);
            return maximum;
        }
    }

    private long totalCores() {
        long total = 0;
        for (Coordinator.WorkerSession worker : Coordinator.workers.values()) total += worker.cores;
        return total;
    }

    private long activeChunks() {
        long total = 0;
        synchronized (Coordinator.chunks) {
            for (Coordinator.Chunk chunk : Coordinator.chunks) if (chunk.assigned) total++;
        }
        return total;
    }

    private long completedChunks() {
        long total = 0;
        synchronized (Coordinator.chunks) {
            for (Coordinator.Chunk chunk : Coordinator.chunks) if (chunk.done) total++;
        }
        return total;
    }

    private long assignmentCount() {
        long total = 0;
        synchronized (Coordinator.chunks) {
            for (Coordinator.Chunk chunk : Coordinator.chunks) total += chunk.generation;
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
        StringBuilder escaped = new StringBuilder(value.length());
        for (char character : value.toCharArray()) {
            switch (character) {
                case '\\' -> escaped.append("\\\\");
                case '"' -> escaped.append("\\\"");
                case '\n' -> escaped.append("\\n");
                case '\r' -> escaped.append("\\r");
                case '\t' -> escaped.append("\\t");
                case '\b' -> escaped.append("\\b");
                case '\f' -> escaped.append("\\f");
                default -> {
                    if (character < 0x20) escaped.append(String.format("\\u%04x", (int) character));
                    else escaped.append(character);
                }
            }
        }
        return escaped.toString();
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

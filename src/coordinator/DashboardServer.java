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
        server.createContext("/api/report/device", this::handleReportDevice);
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
    body { margin: 0; background: #0b1020; color: #e8edf7; font-size: 15px; }
    main { max-width: 1900px; margin: auto; padding: 16px 20px; }
    h1 { font-size: 29px; margin: 0; } h2 { font-size: 19px; margin: 0 0 8px; }
    p { margin: 7px 0; } .muted { color: #b4c0da; line-height: 1.4; }
    .eyebrow { color: #8faeff; font-size: 12px; font-weight: 700; letter-spacing: .12em; text-transform: uppercase; }
    .grid { display: grid; grid-template-columns: repeat(6,minmax(0,1fr)); gap: 10px; margin: 12px 0; }
    .card { background: #151d35; border: 1px solid #304269; border-radius: 10px; padding: 12px; min-width: 0; }
    .metric { font-size: 25px; font-weight: 750; white-space: nowrap; }
    .dashboard-layout { display: grid; grid-template-columns: minmax(0,1.8fr) minmax(410px,0.9fr); gap: 12px; align-items: start; }
    #livePanel, #reportPanel { display: grid; gap: 10px; min-width: 0; }
    #reportPanel { margin: 0 !important; padding: 14px; }
    .section-heading { display:flex; justify-content:space-between; align-items:center; gap:12px; }
    .tag { border:1px solid #4265c5; border-radius:999px; padding:5px 10px; color:#b9caff; white-space:nowrap; font-size:13px; }
    #runInfo { background:#111a30; border-left:3px solid #6489f5; border-radius:5px; padding:8px 10px; overflow-wrap:anywhere; }
    .steps { margin:7px 0 10px; padding-left:22px; color:#b4c0da; line-height:1.5; }
    .command { display:block; overflow-wrap:anywhere; background:#0b1020; border:1px solid #304269; border-radius:6px; padding:9px; margin:6px 0; color:#d7e2ff; font:12px ui-monospace,monospace; }
    .form-grid { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:4px 9px; }
    .form-grid .wide { grid-column:1/-1; }
    #deviceForm label, #reportPanel label { display:block; color:#d4def4; font-size:12px; font-weight:650; margin-top:4px; }
    table { width: 100%; border-collapse: collapse; background: #151d35; }
    th, td { padding: 9px 10px; border-bottom: 1px solid #263457; text-align: left; }
    .alive { color: #55d68b; } .suspected { color: #ffc857; } .failed { color: #ff6577; } .disconnected { color: #9aa7c0; }
    progress { width: 100%; height: 18px; vertical-align: middle; }
    input, select, textarea, button { font: inherit; padding: 8px; margin: 4px 4px 4px 0; }
    input, select, textarea { color: #e8edf7; background: #0b1020; border: 1px solid #425174; border-radius: 5px; }
    textarea { width: 100%; height: 70px; min-height: 50px; display: block; resize: vertical; font-size: 13px; line-height: 1.35; }
    #reportPanel label select, #reportPanel label input, #deviceForm input, #deviceForm select { width: 100%; margin: 3px 0; }
    #reportPanel button, #deviceForm button { cursor: pointer; border: 0; border-radius: 6px; background: #4265c5; color: white; font-size: 13px; font-weight:650; padding:8px 10px; }
    button:disabled { opacity: .5; cursor: default; }
    #events { margin: 0; white-space: pre-wrap; max-height: 185px; overflow: auto; font-size: 12px; line-height: 1.4; }
    #savedCount, #saveMessage { font-size: 12px; min-height:1em; }
    @media (max-width: 1250px) { .grid { grid-template-columns: repeat(3,minmax(0,1fr)); } .dashboard-layout { grid-template-columns: 1fr; } }
    @media (max-width: 620px) { main { padding:10px; } h1 {font-size:23px;} .grid {grid-template-columns:repeat(2,minmax(0,1fr));} .form-grid {grid-template-columns:1fr;} .form-grid .wide {grid-column:auto;} }
  </style>
</head>
<body><main>
  <div class="section-heading"><div><div class="eyebrow">Coordinator live console</div><h1>Parallel & Distributed Hash Cracker</h1></div><div class="tag" id="runTag">Connecting</div></div>
  <p id="state" class="muted">Waiting for the coordinator status API…</p>
  <p id="runInfo" class="muted"></p>
  <div class="grid">
    <div class="card"><div class="muted">Status</div><div id="status" class="metric">-</div></div>
    <div class="card"><div class="muted">Connected / seen workers</div><div id="workers" class="metric">0 / 0</div></div>
    <div class="card"><div class="muted">Aggregate throughput</div><div id="throughput" class="metric">0 H/s</div></div>
    <div class="card"><div class="muted">Keyspace searched</div><div id="percent" class="metric">0%</div></div>
    <div class="card"><div class="muted">Worker CPU threads</div><div id="totalCores" class="metric">0</div></div>
    <div class="card"><div class="muted">Chunks complete / total</div><div id="chunks" class="metric">0 / 0</div></div>
  </div>
  <div class="dashboard-layout">
  <div id="livePanel">
  <div class="card">
    <div class="section-heading"><h2>Search progress</h2><span id="keyspaceText" class="tag">0 of 0 candidates</span></div>
    <progress id="progress" max="100" value="0"></progress>
  </div>
  <div class="card" style="overflow-x:auto">
    <table><thead><tr><th>Worker</th><th>Address</th><th>Health</th><th>CPU threads</th><th>Environment reported by Java</th><th>Current chunk</th><th>Throughput</th><th>Heartbeat</th></tr></thead>
    <tbody id="rows"></tbody></table>
  </div>
  <div class="card"><h2>Coordinator events</h2><pre id="events"></pre></div>
  </div>
  <aside id="reportPanel">
    <section class="card">
      <div class="section-heading"><h2>Run this test</h2><span class="tag">Terminal + dashboard</span></div>
      <ol class="steps"><li>Start or restart the coordinator in its terminal with the target hash, alphabet and length.</li><li>Copy the worker command below; run it on each physical worker with a unique ID.</li><li>Watch workers, chunk sizes, throughput, progress and events here. The dashboard monitors; it does not start searches.</li><li>Save each device's hardware once per run, add recovery/cancellation notes, then export after stopping.</li></ol>
      <label for="coordinatorAddress">Coordinator LAN IP (workers cannot use localhost)</label><input id="coordinatorAddress" autocomplete="off" placeholder="Example: 192.168.1.50" oninput="updateWorkerCommand()">
      <label for="workerId">Worker ID for the next device</label><input id="workerId" value="worker1" autocomplete="off" oninput="updateWorkerCommand()">
      <code id="workerCommand" class="command">Connect to the coordinator to build the worker command.</code>
      <button onclick="copyWorkerCommand()">Copy worker command</button>
    </section>
    <section class="card">
      <h2>Save each physical device</h2>
      <p class="muted">Enter actual hardware once for each device used in this run. Java reports runtime details automatically; these fields record model and installed RAM.</p>
      <div id="deviceForm" class="form-grid">
        <label>Device / worker ID<input id="deviceId" value="PC-A" maxlength="80"></label>
        <label>Role<select id="deviceRole"><option>Coordinator</option><option>Worker PC</option><option>Android phone</option><option>Other physical device</option></select></label>
        <label>Device model<input id="deviceModel" placeholder="e.g. Dell Latitude 5420" maxlength="160"></label>
        <label>Processor<input id="deviceProcessor" placeholder="CPU model" maxlength="160"></label>
        <label>Physical CPU cores<input id="deviceCores" placeholder="e.g. 4" maxlength="40"></label>
        <label>Installed RAM<input id="deviceMemory" placeholder="e.g. 16 GB" maxlength="60"></label>
        <label class="wide">Operating system<input id="deviceOS" placeholder="e.g. Windows 11 / Android 14" maxlength="120"></label>
        <div class="wide"><button onclick="saveDevice()">Save this device to run</button></div>
      </div>
    </section>
    <section class="card">
      <h2>Notes and evidence export</h2>
      <p class="muted">Run samples and events save automatically on the coordinator under <code>report-data</code>. Add measured recovery/cancellation observations here. Screenshots are saved separately.</p>
      <textarea id="notes" placeholder="Example: worker2 killed at 14:05; chunk 7 generation 1 reassigned to worker1 generation 2; all workers acknowledged ABORT in 180 ms."></textarea>
      <button onclick="saveNote()">Save run note</button>
      <p id="saveMessage" class="muted"></p>
      <p><button onclick="downloadEvidence('md')">Download Markdown</button><button onclick="downloadEvidence('csv')">Download CSV</button><button onclick="downloadEvidence('jsonl')">Download JSONL</button><button onclick="downloadEvidence('zip')">Download ZIP snapshot</button></p>
      <p class="muted">For the final complete ZIP, wait until the run ends, then on the coordinator run:<code class="command">java -cp .\\out coordinator.ReportExport zip .\\final-evidence.zip</code></p>
    </section>
  </aside>
  </div>
</main>
<script>
function escapeHtml(value){return String(value).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;').replaceAll('"','&quot;').replaceAll("'",'&#39;')}
function downloadEvidence(format){window.location='/api/report/export?format='+format}
let activeStatus=null;
function updateWorkerCommand(){
  if(!activeStatus)return;
  const address=document.getElementById('coordinatorAddress').value.trim()||'<COORDINATOR_LAN_IP>';
  const worker=document.getElementById('workerId').value.trim();
  const command=/^[A-Za-z0-9_-]+$/.test(worker)
    ? 'java -cp out worker.Worker '+address+' '+activeStatus.coordinatorPort+' '+worker+' '+activeStatus.charset+' '+activeStatus.length+' '+activeStatus.targetHash
    : 'Worker ID can contain letters, numbers, underscores, or hyphens.';
  document.getElementById('workerCommand').textContent=command;
}
async function copyWorkerCommand(){
  const command=document.getElementById('workerCommand').textContent;
  if(command.startsWith('Worker ID'))return;
  try{await navigator.clipboard.writeText(command);document.getElementById('saveMessage').textContent='Worker command copied.'}
  catch(e){const field=document.createElement('textarea');field.value=command;document.body.appendChild(field);field.select();document.execCommand('copy');field.remove();document.getElementById('saveMessage').textContent='Worker command copied.'}
}
async function saveNote(){const note=document.getElementById('notes').value.trim();if(!note)return;const response=await fetch('/api/report/note',{method:'POST',headers:{'Content-Type':'text/plain; charset=utf-8'},body:note});document.getElementById('saveMessage').textContent=response.ok?'Evidence note saved on coordinator.':'Could not save note.';if(response.ok)document.getElementById('notes').value=''}
async function saveDevice(){
  const ids=['deviceId','deviceRole','deviceModel','deviceProcessor','deviceCores','deviceMemory','deviceOS'];
  const details=ids.map(id=>document.getElementById(id).value.trim());
  if(details.some(value=>!value)){document.getElementById('saveMessage').textContent='Fill in all device fields before saving.';return}
  const response=await fetch('/api/report/device',{method:'POST',headers:{'Content-Type':'text/plain; charset=utf-8'},body:details.join('\\n')});
  document.getElementById('saveMessage').textContent=response.ok?'Device details saved to this run.':'Could not save device details.';
}
async function refresh(){
  try {
    const r=await fetch('/api/status');
    if(!r.ok)throw new Error('API unavailable');
    const s=await r.json();
    activeStatus=s;
    if(!document.getElementById('coordinatorAddress').value && location.hostname!=='localhost' && location.hostname!=='127.0.0.1')document.getElementById('coordinatorAddress').value=location.hostname;
    updateWorkerCommand();

    document.getElementById('status').textContent=s.status;
    document.getElementById('runTag').textContent=s.classification+' · '+s.runId.slice(0,8);
    document.getElementById('workers').textContent=s.workerCount+' / '+s.workers.length;
    document.getElementById('throughput').textContent=s.aggregateHashesPerSecond.toLocaleString()+ ' H/s';
    document.getElementById('percent').textContent=s.percentComplete.toFixed(2)+'%';
    document.getElementById('totalCores').textContent=s.totalCores;
    document.getElementById('chunks').textContent=s.completedChunks+' / '+s.chunkCount+' ('+s.activeChunks+' active)';
    document.getElementById('progress').value=s.percentComplete;
    document.getElementById('keyspaceText').textContent=Math.floor(s.keyspaceSize*s.percentComplete/100).toLocaleString()+' of '+s.keyspaceSize.toLocaleString()+' candidates';
    document.getElementById('state').textContent=s.found ? 'Found: '+s.foundPlaintext : s.status;
    document.getElementById('rows').innerHTML=s.workers.map(w =>
      '<tr><td>'+escapeHtml(w.name)+'</td><td>'+escapeHtml(w.address)+'</td><td class="'+escapeHtml(w.health.toLowerCase())+'">'+escapeHtml(w.health)+'</td>'+
      '<td>'+w.cores+'</td><td>'+escapeHtml(w.environment)+'</td><td>'+w.activeChunkSize.toLocaleString()+'</td><td>'+w.hashesPerSecond.toLocaleString()+' H/s</td><td>'+w.lastHeartbeatMs+' ms ago</td></tr>'
    ).join('');
    document.getElementById('events').textContent=s.events.join('\\n');
    document.getElementById('runInfo').textContent='Run '+s.runId+' · '+s.classification+(s.reportLabel?' · label '+s.reportLabel:'')+' · target '+s.targetHash.slice(0,12)+'… · L='+s.length+' · alphabet '+s.charsetSize+' · chunks '+s.minChunkSize+'–'+s.chunkSize+' · target '+s.targetChunkMillis+' ms · saved on coordinator';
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
        json.append("\"coordinatorPort\":").append(Coordinator.coordinatorPort).append(',');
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
        json.append("\"workerCount\":").append(connectedWorkerCount()).append(',');
        json.append("\"totalCores\":").append(totalCores()).append(',');
        json.append("\"activeChunks\":").append(activeChunks()).append(',');
        json.append("\"completedChunks\":").append(completedChunks()).append(',');
        json.append("\"assignmentCount\":").append(assignmentCount()).append(',');
        json.append("\"observedMinChunkSize\":").append(observedChunkSize(true)).append(',');
        json.append("\"observedMaxChunkSize\":").append(observedChunkSize(false)).append(',');
        json.append("\"workers\":[");

        List<String> rows = new ArrayList<>();
        for (Coordinator.WorkerSession worker : Coordinator.workerHistory.values()) {
            boolean connected = Coordinator.workers.get(worker.workerId) == worker && !worker.closed.get();
            String health = connected ? Coordinator.heartbeatMonitor.getStatus(worker.workerId).name() : "DISCONNECTED";
            long heartbeatAge = Math.max(0,
                    System.currentTimeMillis() - worker.lastHeartbeatMillis);
            rows.add("{"
                    + "\"name\":\"" + jsonEscape(worker.workerId) + "\","
                    + "\"address\":\"" + jsonEscape(worker.socket.getRemoteSocketAddress().toString()) + "\","
                    + "\"health\":\"" + health + "\","
                    + "\"connected\":" + connected + ","
                    + "\"cores\":" + worker.cores + ","
                    + "\"environment\":\"" + jsonEscape(worker.environment) + "\","
                    + "\"hashesPerSecond\":" + worker.hashesPerSecond + ","
                    + "\"activeChunkSize\":" + worker.activeChunkSize + ","
                    + "\"lastHeartbeatMs\":" + heartbeatAge
                    + "}");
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

    private void handleReportDevice(HttpExchange exchange) throws IOException {
        if (!"POST".equals(exchange.getRequestMethod()) || Coordinator.reportRecorder == null) {
            exchange.sendResponseHeaders(405, -1);
            exchange.close();
            return;
        }
        String body;
        try (InputStream input = exchange.getRequestBody()) {
            byte[] content = input.readNBytes(8193);
            if (content.length > 8192) {
                exchange.sendResponseHeaders(413, -1);
                exchange.close();
                return;
            }
            body = new String(content, StandardCharsets.UTF_8);
        }
        String[] fields = body.split("\\R", -1);
        if (fields.length != 7) {
            exchange.sendResponseHeaders(400, -1);
            exchange.close();
            return;
        }
        String[] values = new String[fields.length];
        for (int index = 0; index < fields.length; index++) {
            values[index] = fields[index].trim();
            if (values[index].isEmpty() || values[index].length() > 200) {
                exchange.sendResponseHeaders(400, -1);
                exchange.close();
                return;
            }
        }
        Coordinator.reportRecorder.addDeviceSpecifications(values[0], values[1], values[2], values[3], values[4], values[5], values[6]);
        sendText(exchange, "text/plain; charset=utf-8", "saved");
    }

    private String stateName() {
        if (Coordinator.found.get()) return "FOUND";
        if (Coordinator.exhausted.get()) return "EXHAUSTED";
        return "RUNNING";
    }

    private long aggregateThroughput() {
        long total = 0;
        for (Coordinator.WorkerSession worker : reportingWorkers()) {
            total += worker.hashesPerSecond;
        }
        return total;
    }

    private List<Coordinator.WorkerSession> reportingWorkers() {
        boolean finished = Coordinator.found.get() || Coordinator.exhausted.get();
        return (finished ? Coordinator.workerHistory : Coordinator.workers).values().stream()
                .filter(worker -> finished || !worker.closed.get()).toList();
    }

    private int connectedWorkerCount() {
        return (int) Coordinator.workers.values().stream().filter(worker -> !worker.closed.get()).count();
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
        for (Coordinator.WorkerSession worker : reportingWorkers()) total += worker.cores;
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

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
    <table><thead><tr><th>Worker</th><th>Address</th><th>Health</th><th>CPU threads</th><th>Current chunk</th><th>Throughput</th><th>Heartbeat</th></tr></thead>
    <tbody id="rows"></tbody></table>
  </div>
  <div class="card"><h2>Coordinator events</h2><pre id="events"></pre></div>
  </div>
  <section id="reportPanel" class="card">
    <h2>Report data recorder</h2>
    <p class="muted">Keep this dashboard tab open during each test. It saves live status and worker throughput in this browser. For crash and timeout tests, press Finish after recording the coordinator’s recovery message in notes.</p>
    <label>Test <select id="case"><option>Test 1 - Lower bound</option><option>Test 2 - Medium target and cancellation</option><option>Test 3 - Upper bound</option><option>Test 4 - Exhaustion / performance run</option><option>Test 5 - Worker crash recovery</option><option>Test 6 - Heartbeat timeout recovery</option><option>Local parallelism benchmark</option></select></label>
    <label>Run label / compute devices <input id="runLabel" placeholder="e.g. 2 devices, repeat 1"></label>
    <p class="muted">For automatic speedup rows, label performance runs “1 device”, “2 devices”, etc.; label local runs “1 thread” and “N threads”. Start recording before launching workers.</p>
    <p><button id="startCapture" onclick="startCapture()">Start recording this test</button><button id="finishCapture" onclick="finishCapture('MANUAL')" disabled>Finish and save test</button></p>
    <p id="captureState" class="muted">No test is recording.</p>
    <label>Hardware specifications (paste output from each PC; edit names if needed)</label>
    <textarea id="hardware" placeholder="PC A: model, CPU, cores/threads, RAM, OS&#10;PC B: ...&#10;PC C: ..."></textarea>
    <label>Terminal evidence / notes (expected and actual result, recovery chunk and generation, etc.)</label>
    <textarea id="notes" placeholder="Paste or summarize coordinator and worker terminal results here before finishing the test."></textarea>
    <p><button onclick="downloadReport('md')">Download report notes (.md)</button><button onclick="downloadReport('json')">Download raw measurements (.json)</button><button onclick="clearReport()">Clear saved data</button></p>
    <p id="savedCount" class="muted"></p>
  </section>
  </div>
</main>
<script>
const reportKey='disProjectReportDataV1';
let capture=null, failures=0;
function readReport(){try{return JSON.parse(localStorage.getItem(reportKey)||'{"hardware":"","tests":[]}')}catch(e){return {hardware:'',tests:[]}}}
function saveReport(data){localStorage.setItem(reportKey,JSON.stringify(data));renderSavedCount()}
function renderSavedCount(){const d=readReport();document.getElementById('savedCount').textContent=d.tests.length+' saved test run(s). Data is stored in this browser until exported or cleared.';document.getElementById('hardware').value=d.hardware||''}
function startCapture(){if(capture)return;const label=document.getElementById('runLabel').value.trim();capture={test:document.getElementById('case').value,label,recordedAt:new Date().toISOString(),started:null,startMs:0,samples:[],notes:''};document.getElementById('startCapture').disabled=true;document.getElementById('finishCapture').disabled=false;document.getElementById('captureState').textContent='Recording '+capture.test+(label?' ('+label+')':'')+'.';}
function finishCapture(reason){if(!capture)return;capture.ended=new Date().toISOString();capture.elapsedSeconds=capture.startMs?Math.round((Date.now()-capture.startMs)/100)/10:0;capture.stopReason=reason;capture.notes=document.getElementById('notes').value.trim();const d=readReport();d.hardware=document.getElementById('hardware').value.trim();d.tests.push(capture);saveReport(d);document.getElementById('captureState').textContent='Saved '+capture.test+' ('+capture.elapsedSeconds+' seconds, '+capture.samples.length+' metric samples).';capture=null;document.getElementById('notes').value='';document.getElementById('startCapture').disabled=false;document.getElementById('finishCapture').disabled=true;}
function downloadFile(name,body,type){const a=document.createElement('a');a.href=URL.createObjectURL(new Blob([body],{type}));a.download=name;a.click();URL.revokeObjectURL(a.href)}
function downloadReport(kind){
  const d=readReport();d.hardware=document.getElementById('hardware').value.trim();saveReport(d);
  if(kind==='json'){downloadFile('distributed-search-report-data.json',JSON.stringify(d,null,2),'application/json');return}
  let out='# Distributed SHA-256 Search — Test Evidence\\n\\nGenerated: '+new Date().toLocaleString()+'\\n\\n## Hardware tested\\n\\n'+(d.hardware||'_Add each PC’s actual hardware output in the dashboard._')+'\\n\\n## Six required cases\\n\\n| Case | Captured runs |\\n|---|---:|\\n';
  const required=['Test 1 - Lower bound','Test 2 - Medium target and cancellation','Test 3 - Upper bound','Test 4 - Exhaustion / performance run','Test 5 - Worker crash recovery','Test 6 - Heartbeat timeout recovery'];
  for(const name of required){const count=d.tests.filter(t=>t.test===name).length;out+='| '+name+' | '+(count||'Not recorded')+' |\\n'}
  out+='\\n## Test and performance results\\n\\n| Test / run | Started | Elapsed (s) | Result | Max workers | Max CPU threads | Mean aggregate H/s | Peak aggregate H/s | Assignments | Completed / total chunks | Max chunk size | Keyspace | Samples |\\n|---|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|\\n';
  for(const t of d.tests){const samples=t.samples||[];const last=samples.at(-1)||{};const rates=samples.map(x=>x.aggregateHashesPerSecond||0);const peak=Math.max(0,...rates);const meanRate=rates.length?Math.round(rates.reduce((a,b)=>a+b,0)/rates.length):0;const maxWorkers=Math.max(0,...samples.map(x=>x.workers?.length||0));const maxCores=Math.max(0,...samples.map(x=>x.totalCores||0));const c=t.config||{};out+='| '+t.test+(t.label?' — '+t.label:'')+' | '+t.started+' | '+(t.elapsedSeconds??'')+' | '+(last.status||t.stopReason||'Not captured')+(last.foundPlaintext?' ('+last.foundPlaintext+')':'')+' | '+maxWorkers+' | '+maxCores+' | '+meanRate+' | '+peak+' | '+(last.assignmentCount??'')+' | '+(last.completedChunks??'')+' / '+(c.chunkCount??'')+' | '+(c.maxChunkSize??'')+' | '+(c.keyspaceSize??'')+' | '+samples.length+' |\\n'}
  const perf=d.tests.filter(t=>t.test===required[3]);const groups=new Map();for(const t of perf){const m=(t.label||'').match(/^\\s*(\\d+)\\s*(?:physical\\s+|compute\\s+)?(?:devices?|workers?|pcs?)\\b/i);if(m&&Number.isFinite(t.elapsedSeconds)){const n=Number(m[1]);const a=groups.get(n)||[];a.push(t.elapsedSeconds);groups.set(n,a)}}
  out+='\\n## Exhaustion speedup comparison data\\n\\nLabel Test 4 runs as “1 device”, “2 devices”, etc. Values below use the mean elapsed time across recorded repeats. Speedup is baseline mean time divided by that configuration’s mean time.\\n\\n| Physical compute devices | Runs | Mean elapsed (s) | Speedup |\\n|---:|---:|---:|---:|\\n';const baseline=groups.get(1);const baselineMean=baseline?.reduce((a,b)=>a+b,0)/(baseline?.length||1);for(const [n,values] of [...groups.entries()].sort((a,b)=>a[0]-b[0])){const mean=values.reduce((a,b)=>a+b,0)/values.length;out+='| '+n+' | '+values.length+' | '+mean.toFixed(2)+' | '+(baseline? (baselineMean/mean).toFixed(2)+'×':'Record a 1-device baseline')+' |\\n'}
  const parallel=d.tests.filter(t=>t.test==='Local parallelism benchmark');const threadGroups=new Map();for(const t of parallel){const m=(t.label||'').match(/^\\s*(\\d+)\\s*threads?\\b/i);if(m&&Number.isFinite(t.elapsedSeconds)){const n=Number(m[1]);const a=threadGroups.get(n)||[];a.push(t.elapsedSeconds);threadGroups.set(n,a)}}
  out+='\\n## Single-machine parallel speedup\\n\\nLabel runs “1 thread” and “N threads” where N is the physical core count selected with `-Dworker.threads=N`.\\n\\n| Threads | Runs | Mean elapsed (s) | Speedup vs 1 thread |\\n|---:|---:|---:|---:|\\n';const single=threadGroups.get(1);const singleMean=single?.reduce((a,b)=>a+b,0)/(single?.length||1);for(const [n,values] of [...threadGroups.entries()].sort((a,b)=>a[0]-b[0])){const mean=values.reduce((a,b)=>a+b,0)/values.length;out+='| '+n+' | '+values.length+' | '+mean.toFixed(2)+' | '+(single?(singleMean/mean).toFixed(2)+'×':'Record a 1-thread baseline')+' |\\n'}
  out+='\\n## Per-worker throughput samples\\n';
  for(const t of d.tests){const stats=new Map();for(const sample of t.samples||[]){for(const w of sample.workers||[]){const item=stats.get(w.name)||{address:w.address,cores:w.cores,values:[],chunkSizes:[]};item.values.push(Number(w.hashesPerSecond)||0);if(w.activeChunkSize>0)item.chunkSizes.push(Number(w.activeChunkSize));stats.set(w.name,item)}}if(stats.size){out+='\\n### '+t.test+(t.label?' — '+t.label:'')+'\\n\\n| Worker | Address | CPU threads | Average H/s | Peak H/s | Observed chunk sizes |\\n|---|---|---:|---:|---:|---:|\\n';for(const [name,item] of stats){const avg=Math.round(item.values.reduce((a,b)=>a+b,0)/item.values.length);const top=Math.max(...item.values);const sizes=item.chunkSizes.length?Math.min(...item.chunkSizes).toLocaleString()+'–'+Math.max(...item.chunkSizes).toLocaleString():'not sampled';out+='| '+name+' | '+item.address+' | '+item.cores+' | '+avg+' | '+top+' | '+sizes+' |\\n'}}}
  out+='\\n## Coordinator event evidence\\n';for(const t of d.tests){const events=t.samples?.at(-1)?.events||[];if(events.length)out+='\\n### '+t.test+(t.label?' — '+t.label:'')+'\\n\\n```text\\n'+events.join('\\n')+'\\n```\\n'}
  out+='\\n## Captured terminal evidence and notes\\n';for(const t of d.tests)out+='\\n### '+t.test+(t.label?' — '+t.label:'')+'\\n\\n'+(t.notes||'_No terminal notes entered._')+'\\n';
  out+='\\n## Screenshot evidence\\n\\nSave dashboard screenshots separately with the test name and run label. Use Win+Shift+S while the test is active; include the worker table, throughput, progress, chunk counters, and event list. Keep screenshots for crash/timeout tests alongside the coordinator terminal recovery lines.\\n';
  out+='\\n## Required report analysis to complete\\n\\n- Speedup = single-device elapsed time / multi-device elapsed time. Use matched Test 4 exhaustion runs with the same search settings. Label each run with its physical compute-device count.\\n- Explain the measured effect of chunk size on assignment/network overhead and slow-worker stragglers. Chunks adapt per worker from 50,000 to 500,000 candidates, targeting about two seconds based on reported throughput; use the observed per-worker ranges above in your analysis.\\n- Describe recovery from Tests 5–6 and global cancellation from Test 2 using the terminal evidence above. Include measured cancellation time and check it is under the required one second.\\n- The assignment asks for a concise two-page report. This file is supporting evidence to use when writing that report.\\n';
  downloadFile('distributed-search-report-notes.md',out,'text/markdown')
}
function clearReport(){if(!confirm('Delete saved report measurements in this browser?'))return;localStorage.removeItem(reportKey);renderSavedCount()}
async function refresh(){
  try {
    const r=await fetch('/api/status');
    if(!r.ok)throw new Error('API unavailable');
    const s=await r.json();
    failures=0;
    document.getElementById('status').textContent=s.status;
    document.getElementById('workers').textContent=s.workers.length;
    document.getElementById('throughput').textContent=s.aggregateHashesPerSecond.toLocaleString()+ ' H/s';
    document.getElementById('percent').textContent=s.percentComplete.toFixed(2)+'%';
    document.getElementById('totalCores').textContent=s.totalCores;
    document.getElementById('chunks').textContent=s.completedChunks+' / '+s.chunkCount+' ('+s.activeChunks+' active)';
    document.getElementById('progress').value=s.percentComplete;
    document.getElementById('state').textContent=s.found ? 'Found: '+s.foundPlaintext : s.status;
    document.getElementById('rows').innerHTML=s.workers.map(w =>
      '<tr><td>'+w.name+'</td><td>'+w.address+'</td><td class="'+w.health.toLowerCase()+'">'+w.health+'</td>'+
      '<td>'+w.cores+'</td><td>'+w.activeChunkSize.toLocaleString()+'</td><td>'+w.hashesPerSecond.toLocaleString()+' H/s</td><td>'+w.lastHeartbeatMs+' ms ago</td></tr>'
    ).join('');
    document.getElementById('events').textContent=s.events.join('\\n');
    if(capture){if(!capture.startMs&&s.assignmentCount>0){capture.startMs=Date.now();capture.started=new Date(capture.startMs).toISOString();}capture.config={length:s.length,charsetSize:s.charsetSize,minChunkSize:s.minChunkSize,maxChunkSize:s.chunkSize,targetChunkMillis:s.targetChunkMillis,keyspaceSize:s.keyspaceSize,chunkCount:s.chunkCount};capture.samples.push({time:new Date().toISOString(),status:s.status,foundPlaintext:s.foundPlaintext,percentComplete:s.percentComplete,aggregateHashesPerSecond:s.aggregateHashesPerSecond,totalCores:s.totalCores,activeChunks:s.activeChunks,completedChunks:s.completedChunks,assignmentCount:s.assignmentCount,workers:s.workers,events:s.events});if(s.found||s.exhausted)finishCapture(s.status);}
  } catch(e) { document.getElementById('state').textContent='Dashboard API unavailable';failures++;if(capture&&failures>=3)finishCapture('API_STOPPED'); }
}
renderSavedCount();setInterval(refresh,1000); refresh();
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
        json.append("\"length\":").append(Coordinator.configuredLength).append(',');
        json.append("\"charsetSize\":").append(Coordinator.configuredCharset.length()).append(',');
        json.append("\"chunkSize\":").append(Coordinator.CHUNK_SIZE).append(',');
        json.append("\"minChunkSize\":").append(Coordinator.MIN_CHUNK_SIZE).append(',');
        json.append("\"targetChunkMillis\":").append(Coordinator.TARGET_CHUNK_MILLIS).append(',');
        json.append("\"keyspaceSize\":").append(keyspaceSize()).append(',');
        json.append("\"chunkCount\":").append(Coordinator.chunks.size()).append(',');
        json.append("\"totalCores\":").append(totalCores()).append(',');
        json.append("\"activeChunks\":").append(activeChunks()).append(',');
        json.append("\"completedChunks\":").append(completedChunks()).append(',');
        json.append("\"assignmentCount\":").append(assignmentCount()).append(',');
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
                        + "\"activeChunkSize\":" + worker.activeChunkSize + ","
                        + "\"lastHeartbeatMs\":" + heartbeatAge
                        + "}");
            }
        }
        json.append(String.join(",", rows)).append("],\"events\":[");
        List<String> events = new ArrayList<>();
        for (String event : Coordinator.events) events.add("\"" + jsonEscape(event) + "\"");
        json.append(String.join(",", events)).append("]}");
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

    private long keyspaceSize() {
        synchronized (Coordinator.chunks) {
            if (Coordinator.chunks.isEmpty()) return 0;
            return Coordinator.chunks.get(Coordinator.chunks.size() - 1).to;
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

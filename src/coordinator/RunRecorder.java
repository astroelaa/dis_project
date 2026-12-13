package coordinator;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.UUID;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import java.io.ByteArrayOutputStream;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/** Coordinator-side append-only evidence capture. One coordinator process is one run. */
public final class RunRecorder implements AutoCloseable {
    private static final Path DIRECTORY = Path.of("report-data");
    private static final Path JSONL = DIRECTORY.resolve("runs.jsonl");
    private static final Path CSV = DIRECTORY.resolve("samples.csv");
    private final String runId = UUID.randomUUID().toString();
    private final String label = System.getProperty("report.label", "");
    private final DashboardServer dashboard;
    private volatile long startedNanos;
    private final ScheduledExecutorService sampler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread thread = new Thread(r, "report-recorder");
        thread.setDaemon(true);
        return thread;
    });
    private volatile String classification;
    private volatile boolean closed;
    private final AtomicLong maxObservedWorkers = new AtomicLong();
    private final AtomicLong maxObservedWorkerThreads = new AtomicLong();

    public RunRecorder(DashboardServer dashboard) throws IOException {
        this.dashboard = dashboard;
        Files.createDirectories(DIRECTORY);
        if (Files.notExists(CSV)) append(CSV, "runId,recordType,classification,label,sampledAt,status,elapsedSeconds,found,foundPlaintext,percentComplete,aggregateHashesPerSecond,workers,totalCores,activeChunks,completedChunks,chunkCount,assignmentCount,keyspaceSize,observedMinChunkSize,observedMaxChunkSize,maxObservedWorkers,maxObservedWorkerThreads\n");
        classification = classify(Coordinator.configuredHash, Coordinator.configuredLength, Coordinator.configuredCharset);
        append(JSONL, "{\"type\":\"START\",\"runId\":\"" + runId + "\",\"startedAt\":\"" + Instant.now()
                + "\",\"classification\":\"" + escape(classification) + "\",\"label\":\"" + escape(label)
                + "\",\"targetHash\":\"" + Coordinator.configuredHash + "\",\"length\":" + Coordinator.configuredLength
                + ",\"charset\":\"" + escape(Coordinator.configuredCharset) + "\",\"keyspaceSize\":" + dashboard.keyspaceSize()
                + ",\"minChunkSize\":" + Coordinator.MIN_CHUNK_SIZE + ",\"maxChunkSize\":" + Coordinator.CHUNK_SIZE
                + ",\"targetChunkMillis\":" + Coordinator.TARGET_CHUNK_MILLIS
                + ",\"coordinator\":\"" + escape(coordinatorHardware()) + "\"}\n");
        sampler.scheduleAtFixedRate(this::recordSample, 1, 1, TimeUnit.SECONDS);
    }

    public String runId() { return runId; }
    public String classification() { return classification; }
    public String label() { return label; }
    public long maxObservedWorkers() { return maxObservedWorkers.get(); }
    public long maxObservedWorkerThreads() { return maxObservedWorkerThreads.get(); }
    public double elapsedSeconds() {
        long start = startedNanos;
        if (start == 0) return 0;
        long end = Coordinator.searchFinishedNanos == 0 ? System.nanoTime() : Coordinator.searchFinishedNanos;
        return Math.max(0, Math.round((end - start) / 1_000_000.0) / 1000.0);
    }

    public void markSearchStarted() {
        if (startedNanos == 0) startedNanos = System.nanoTime();
    }

    public synchronized void recordSample() {
        if (closed) return;
        try {
            String snapshot = dashboard.recorderSnapshotJson();
            maxObservedWorkers.accumulateAndGet(Long.parseLong(number(snapshot, "workerCount")), Math::max);
            maxObservedWorkerThreads.accumulateAndGet(Long.parseLong(number(snapshot, "totalCores")), Math::max);
            double elapsed = elapsedSeconds();
            String timestamp = Instant.now().toString();
            append(JSONL, "{\"type\":\"SAMPLE\",\"runId\":\"" + runId + "\",\"classification\":\""
                    + escape(classification) + "\",\"label\":\"" + escape(label) + "\",\"sampledAt\":\""
                    + timestamp + "\",\"elapsedSeconds\":" + elapsed + ",\"snapshot\":" + snapshot + "}\n");
            writeCsv(snapshot, timestamp, elapsed, "SAMPLE");
        } catch (IOException e) {
            Coordinator.recordEvent("Report recorder write failed: " + e.getMessage());
        }
    }

    public void recordEvent(String event) {
        if (closed) return;
        if (event.contains("heartbeat timeout")) classification = "Test 6 - Heartbeat timeout recovery";
        else if (event.contains(" failed (disconnected)")) classification = "Test 5 - Worker crash recovery";
        maxObservedWorkers.accumulateAndGet(eventNumber(event, "connectedWorkerCount"), Math::max);
        maxObservedWorkerThreads.accumulateAndGet(eventNumber(event, "totalWorkerThreads"), Math::max);
        try {
            append(JSONL, "{\"type\":\"EVENT\",\"runId\":\"" + runId + "\",\"classification\":\""
                    + escape(classification) + "\",\"at\":\"" + Instant.now() + "\",\"event\":\"" + escape(event) + "\"}\n");
        } catch (IOException e) {
            System.err.println("Report event could not be saved: " + e.getMessage());
        }
    }

    public synchronized void addNote(String note) throws IOException {
        append(JSONL, "{\"type\":\"NOTE\",\"runId\":\"" + runId + "\",\"at\":\"" + Instant.now()
                + "\",\"note\":\"" + escape(note) + "\"}\n");
    }

    public synchronized void addDeviceSpecifications(String deviceId, String role, String model,
                                                       String processor, String physicalCores,
                                                       String installedMemory, String operatingSystem) throws IOException {
        append(JSONL, "{\"type\":\"DEVICE\",\"runId\":\"" + runId + "\",\"at\":\"" + Instant.now()
                + "\",\"deviceId\":\"" + escape(deviceId) + "\",\"role\":\"" + escape(role)
                + "\",\"model\":\"" + escape(model) + "\",\"processor\":\"" + escape(processor)
                + "\",\"physicalCores\":\"" + escape(physicalCores) + "\",\"installedMemory\":\""
                + escape(installedMemory) + "\",\"operatingSystem\":\"" + escape(operatingSystem) + "\"}\n");
    }

    @Override public synchronized void close() {
        if (closed) return;
        sampler.shutdownNow();
        recordSample();
        closed = true;
        try {
            append(JSONL, "{\"type\":\"END\",\"runId\":\"" + runId + "\",\"endedAt\":\"" + Instant.now()
                    + "\",\"classification\":\"" + escape(classification) + "\",\"label\":\"" + escape(label) + "\",\"status\":\""
                    + (Coordinator.found.get() ? "FOUND" : Coordinator.exhausted.get() ? "EXHAUSTED" : "STOPPED")
                    + "\",\"elapsedSeconds\":" + elapsedSeconds() + ",\"maxObservedWorkers\":" + maxObservedWorkers.get()
                    + ",\"maxObservedWorkerThreads\":" + maxObservedWorkerThreads.get()
                    + ",\"snapshot\":" + dashboard.recorderSnapshotJson() + "}\n");
            writeCsv(dashboard.recorderSnapshotJson(), Instant.now().toString(), elapsedSeconds(), "END");
        } catch (IOException e) {
            System.err.println("Report end record could not be saved: " + e.getMessage());
        }
    }

    public static synchronized byte[] export(String format) throws IOException {
        byte[] jsonl = Files.exists(JSONL) ? Files.readAllBytes(JSONL) : new byte[0];
        if (format.equals("jsonl")) return jsonl;
        if (format.equals("csv")) return Files.exists(CSV) ? Files.readAllBytes(CSV) : new byte[0];
        String markdown = markdown(jsonl);
        if (format.equals("md")) return markdown.getBytes(StandardCharsets.UTF_8);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ZipOutputStream zip = new ZipOutputStream(bytes, StandardCharsets.UTF_8)) {
            put(zip, "runs.jsonl", jsonl);
            put(zip, "samples.csv", Files.exists(CSV) ? Files.readAllBytes(CSV) : new byte[0]);
            put(zip, "README.md", markdown.getBytes(StandardCharsets.UTF_8));
            put(zip, "speedup-chart.svg", speedupChart(jsonl).getBytes(StandardCharsets.UTF_8));
        }
        return bytes.toByteArray();
    }

    private static String markdown(byte[] content) {
        String[] lines = new String(content, StandardCharsets.UTF_8).split("\\R");
        Map<String, String> starts = new LinkedHashMap<>();
        Map<String, String> ends = new LinkedHashMap<>();
        for (String line : lines) {
            String id = string(line, "runId");
            if ("START".equals(string(line, "type"))) starts.put(id, line);
            if ("END".equals(string(line, "type"))) ends.put(id, line);
        }
        StringBuilder report = new StringBuilder("# Coordinator run evidence\n\n")
                .append("Coordinator measurements are recorded automatically. Worker counts and labels are measurements or user-provided labels; they do not verify distinct physical devices. Missing END records mean the run was interrupted and is incomplete.\n\n")
                .append("## Runs\n\n| Run ID | Classification | Label | Status | Elapsed seconds | Max worker processes | Max reported worker threads |\n|---|---|---|---|---:|---:|---:|\n");
        for (Map.Entry<String, String> entry : starts.entrySet()) {
            String end = ends.get(entry.getKey());
            String start = entry.getValue();
            report.append("| ").append(entry.getKey()).append(" | ").append(reportClassification(start, end))
                    .append(" | ").append(string(end == null ? start : end, "label"))
                    .append(" | ").append(end == null ? "INCOMPLETE" : string(end, "status"))
                    .append(" | ").append(end == null ? "" : number(end, "elapsedSeconds"))
                    .append(" | ").append(end == null ? "" : number(end, "maxObservedWorkers"))
                    .append(" | ").append(end == null ? "" : number(end, "maxObservedWorkerThreads")).append(" |\n");
        }
        appendSpeedups(report, starts, ends, false);
        appendSpeedups(report, starts, ends, true);
        appendChunkMeasurements(report, starts, ends);
        appendObservedAssignmentSizes(report, lines, starts);
        appendDeviceSpecifications(report, lines);
        appendProtocolExplanation(report, lines, starts);
        report.append("\n## Raw evidence\n\n```jsonl\n").append(new String(content, StandardCharsets.UTF_8)).append("```\n");
        return report.toString();
    }

    private static void appendDeviceSpecifications(StringBuilder report, String[] lines) {
        Map<String, String> devices = new LinkedHashMap<>();
        for (String line : lines) {
            if (!"DEVICE".equals(string(line, "type"))) continue;
            String deviceId = string(line, "deviceId");
            String row = "| " + markdownCell(deviceId) + " | "
                    + markdownCell(string(line, "role")) + " | " + markdownCell(string(line, "model")) + " | "
                    + markdownCell(string(line, "processor")) + " | " + markdownCell(string(line, "physicalCores")) + " | "
                    + markdownCell(string(line, "installedMemory")) + " | "
                    + markdownCell(string(line, "operatingSystem")) + " |";
            devices.put(deviceId, row);
        }
        if (devices.isEmpty()) return;
        report.append("\n## Physical device specifications (entered by team)\n\n")
                .append("| Device ID | Role | Model | Processor | Physical cores | Installed memory | Operating system |\n")
                .append("|---|---|---|---|---:|---:|---|\n");
        devices.values().forEach(device -> report.append(device).append('\n'));
    }

    private static void appendObservedAssignmentSizes(StringBuilder report, String[] lines,
                                                       Map<String, String> starts) {
        Pattern assignment = Pattern.compile("Assigned chunk \\d+ generation \\d+ size (\\d+) to ([^ ]+)");
        Map<String, long[]> sizesByRunAndWorker = new java.util.TreeMap<>();
        for (String line : lines) {
            if (!"EVENT".equals(string(line, "type"))) continue;
            Matcher match = assignment.matcher(string(line, "event"));
            if (!match.find()) continue;
            String key = string(line, "runId") + "\t" + match.group(2);
            long size = Long.parseLong(match.group(1));
            long[] stats = sizesByRunAndWorker.computeIfAbsent(key,
                    ignored -> new long[]{0, 0, Long.MAX_VALUE, Long.MIN_VALUE});
            stats[0]++;
            stats[1] += size;
            stats[2] = Math.min(stats[2], size);
            stats[3] = Math.max(stats[3], size);
        }
        report.append("\n## Observed adaptive assignment sizes\n\n")
                .append("Sizes are taken from coordinator assignment events and grouped by run and worker. Older event records without an explicit size cannot be reconstructed. This table documents adaptive sizing; use the fixed-size exhaustion table above for controlled chunk-size comparisons.\n\n")
                .append("| Run | Setup label | Worker | Sized assignments | Minimum candidates | Average candidates | Maximum candidates |\n")
                .append("|---|---|---|---:|---:|---:|---:|\n");
        if (sizesByRunAndWorker.isEmpty()) {
            report.append("| No size-bearing assignment events recorded | | | | | | |\n");
            return;
        }
        for (Map.Entry<String, long[]> entry : sizesByRunAndWorker.entrySet()) {
            String[] parts = entry.getKey().split("\t", 2);
            String start = starts.get(parts[0]);
            long[] stats = entry.getValue();
            String shortRunId = parts[0].substring(0, Math.min(8, parts[0].length()));
            String label = start == null ? "" : string(start, "label");
            report.append("| ").append(shortRunId).append(" | ").append(markdownCell(label)).append(" | ")
                    .append(markdownCell(parts[1])).append(" | ").append(stats[0]).append(" | ")
                    .append(stats[2]).append(" | ")
                    .append(String.format(java.util.Locale.ROOT, "%.1f", (double) stats[1] / stats[0]))
                    .append(" | ").append(stats[3]).append(" |\n");
        }
    }

    private static String markdownCell(String value) {
        return value.replace("|", "\\|").replace("\r", " ").replace("\n", " ");
    }

    private static String reportClassification(String start, String end) {
        String endClassification = end == null ? "" : string(end, "classification");
        if (endClassification.startsWith("Test 5 -") || endClassification.startsWith("Test 6 -")) {
            return endClassification;
        }
        String configured = classify(string(start, "targetHash"),
                Integer.parseInt(number(start, "length")), string(start, "charset"));
        return "Custom / Unclassified Run".equals(configured)
                ? string(end == null ? start : end, "classification") : configured;
    }

    private static void appendChunkMeasurements(StringBuilder report, Map<String, String> starts, Map<String, String> ends) {
        Map<String, List<double[]>> groups = new java.util.TreeMap<>();
        for (Map.Entry<String, String> entry : ends.entrySet()) {
            String end = entry.getValue();
            if (!"EXHAUSTED".equals(string(end, "status"))) continue;
            String start = starts.get(entry.getKey());
            if (start == null) continue;
            String range = number(start, "minChunkSize") + "-" + number(start, "maxChunkSize");
            String label = string(end, "label");
            String groupingKey = range + "\t" + label + "\t" + searchConfiguration(start);
            groups.computeIfAbsent(groupingKey, ignored -> new ArrayList<>()).add(new double[]{
                    Double.parseDouble(number(end, "elapsedSeconds")),
                    Double.parseDouble(number(end, "assignmentCount"))});
        }
        if (groups.isEmpty()) return;
        report.append("\n## Exhaustion results by configured chunk range\n\nCompare rows only when the alphabet, length, hash, and physical hardware were kept the same. Adaptive runs use a range; fixed-size runs set the minimum and maximum to the same value.\n\n")
                .append("**Trade-off to discuss:** Smaller fixed chunks create more assignment messages, but limit how much unfinished work can remain with a slower worker near the end. Larger chunks reduce assignment overhead, but may increase end-of-search waiting on slower workers. Compare each row's measured elapsed time and assignment count; the best size depends on the measured devices and network.\n\n")
                .append("| Minimum-maximum candidates | Setup label | Search configuration | Runs | Mean elapsed (s) | Mean assignments |\n|---:|---|---|---:|---:|---:|\n");
        for (Map.Entry<String, List<double[]>> entry : groups.entrySet()) {
            double elapsed = entry.getValue().stream().mapToDouble(value -> value[0]).average().orElse(0);
            double assignments = entry.getValue().stream().mapToDouble(value -> value[1]).average().orElse(0);
            String[] group = entry.getKey().split("\\t", 3);
            report.append("| ").append(markdownCell(group[0])).append(" | ").append(markdownCell(group[1]))
                    .append(" | ").append(markdownCell(group[2])).append(" | ").append(entry.getValue().size()).append(" | ")
                    .append(String.format(java.util.Locale.ROOT, "%.2f", elapsed)).append(" | ")
                    .append(String.format(java.util.Locale.ROOT, "%.1f", assignments)).append(" |\n");
        }
    }

    private static void appendSpeedups(StringBuilder report, Map<String, String> starts,
                                       Map<String, String> ends, boolean threads) {
        Map<String, Map<Integer, List<Double>>> configurations = new java.util.TreeMap<>();
        for (Map.Entry<String, String> entry : ends.entrySet()) {
            String end = entry.getValue();
            String start = starts.get(entry.getKey());
            if (start == null) continue;
            String label = string(end, "label");
            Matcher matcher = Pattern.compile(threads ? "(?i)^\\s*(\\d+)\\s*threads?\\b.*" : "(?i)^\\s*(\\d+)\\s*(?:physical\\s+)?(?:compute\\s+)?devices?\\b.*").matcher(label);
            if (!matcher.matches() || !"EXHAUSTED".equals(string(end, "status"))) continue;
            int count = Integer.parseInt(matcher.group(1));
            String configuration = searchConfiguration(start);
            configurations.computeIfAbsent(configuration, ignored -> new java.util.TreeMap<>())
                    .computeIfAbsent(count, ignored -> new ArrayList<>())
                    .add(Double.parseDouble(number(end, "elapsedSeconds")));
        }
        if (configurations.isEmpty()) return;
        String unit = threads ? "Threads" : "Labeled physical compute devices";
        String baselineName = threads ? "1 thread" : "1 device";
        report.append("\n## ").append(threads ? "Local thread" : "Distributed device").append(" speedup from exhaustion runs\n\n")
                .append("Counts come from the optional report label and must be checked against the actual test setup. Each table only combines matching target, alphabet, length, and chunk limits.\n");
        for (Map.Entry<String, Map<Integer, List<Double>>> configuration : configurations.entrySet()) {
            report.append("\nSearch configuration: ").append(configuration.getKey())
                    .append("\n\n| ").append(unit).append(" | Runs | Mean elapsed (s) | Speedup vs baseline |\n|---:|---:|---:|---:|\n");
            List<Double> baseline = configuration.getValue().get(1);
            double base = baseline == null ? 0 : baseline.stream().mapToDouble(Double::doubleValue).average().orElse(0);
            for (Map.Entry<Integer, List<Double>> entry : configuration.getValue().entrySet()) {
                double mean = entry.getValue().stream().mapToDouble(Double::doubleValue).average().orElse(0);
                String speedup = entry.getKey() == 1 ? "1.00x" : base > 0 && mean > 0
                        ? String.format(java.util.Locale.ROOT, "%.2fx", base / mean) : "needs " + baselineName;
                report.append("| ").append(entry.getKey()).append(" | ").append(entry.getValue().size()).append(" | ")
                        .append(String.format(java.util.Locale.ROOT, "%.2f", mean)).append(" | ").append(speedup).append(" |\n");
            }
        }
    }

    private static String speedupChart(byte[] content) {
        String[] lines = new String(content, StandardCharsets.UTF_8).split("\\R");
        Map<String, String> starts = new LinkedHashMap<>(), ends = new LinkedHashMap<>();
        for (String line : lines) {
            String id = string(line, "runId");
            if ("START".equals(string(line, "type"))) starts.put(id, line);
            if ("END".equals(string(line, "type"))) ends.put(id, line);
        }
        Map<String, Map<Integer, List<Double>>> groups = new java.util.TreeMap<>();
        for (Map.Entry<String, String> entry : ends.entrySet()) {
            String end = entry.getValue(), start = starts.get(entry.getKey());
            if (start == null || !"EXHAUSTED".equals(string(end, "status"))) continue;
            Matcher label = Pattern.compile("(?i)^\\s*(\\d+)\\s*(?:physical\\s+)?(?:compute\\s+)?devices?\\b.*")
                    .matcher(string(end, "label"));
            if (!label.matches()) continue;
            groups.computeIfAbsent(searchConfiguration(start), ignored -> new java.util.TreeMap<>())
                    .computeIfAbsent(Integer.parseInt(label.group(1)), ignored -> new ArrayList<>())
                    .add(Double.parseDouble(number(end, "elapsedSeconds")));
        }
        List<Map.Entry<String, Map<Integer, List<Double>>>> chartGroups = groups.entrySet().stream()
                .filter(group -> group.getValue().containsKey(1)).toList();
        int height = 100 + chartGroups.stream().mapToInt(group -> 50 + group.getValue().size() * 34).sum();
        StringBuilder svg = new StringBuilder("<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"1000\" height=\"")
                .append(height).append("\" viewBox=\"0 0 1000 ").append(height)
                .append("\"><style>text{font:15px Arial,sans-serif;fill:#172033}.title{font-size:23px;font-weight:bold}.bar{fill:#3976d2}</style><rect width=\"100%\" height=\"100%\" fill=\"white\"/><text x=\"24\" y=\"38\" class=\"title\">Physical-device speedup</text>");
        if (chartGroups.isEmpty()) {
            svg.append("<text x=\"24\" y=\"82\">No matching completed exhaustion runs with a 1-device baseline are recorded.</text>");
        } else {
            int y = 78;
            for (Map.Entry<String, Map<Integer, List<Double>>> group : chartGroups) {
                double base = group.getValue().get(1).stream().mapToDouble(Double::doubleValue).average().orElse(0);
                double maxSpeedup = group.getValue().values().stream().mapToDouble(times -> {
                    double mean = times.stream().mapToDouble(Double::doubleValue).average().orElse(0);
                    return mean > 0 ? base / mean : 1;
                }).max().orElse(1);
                svg.append("<text x=\"24\" y=\"").append(y).append("\">Configuration: ")
                        .append(xmlEscape(group.getKey())).append("</text>");
                y += 20;
                for (Map.Entry<Integer, List<Double>> run : group.getValue().entrySet()) {
                    double mean = run.getValue().stream().mapToDouble(Double::doubleValue).average().orElse(0);
                    double speedup = mean > 0 ? base / mean : 0;
                    int width = (int) Math.max(1, 620 * speedup / Math.max(1, maxSpeedup));
                    svg.append("<text x=\"24\" y=\"").append(y + 17).append("\">").append(run.getKey()).append(" device(s)</text>")
                            .append("<rect class=\"bar\" x=\"145\" y=\"").append(y).append("\" width=\"")
                            .append(width).append("\" height=\"22\" rx=\"4\"/><text x=\"").append(155 + width)
                            .append("\" y=\"").append(y + 17).append("\">")
                            .append(String.format(java.util.Locale.ROOT, "%.2fx", speedup)).append("</text>");
                    y += 34;
                }
                y += 28;
            }
        }
        return svg.append("</svg>").toString();
    }

    private static String xmlEscape(String value) {
        return value.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\"", "&quot;");
    }

    private static void appendProtocolExplanation(StringBuilder report, String[] lines,
                                                  Map<String, String> starts) {
        report.append("\n## Architecture notes for the report\n\n")
                .append("**Fault recovery:** The coordinator detects a worker disconnect or missed-heartbeat timeout, returns that worker's unfinished range to the queue, and assigns it again with a higher generation number. An old `NOTFOUND` result cannot complete a newer assignment. A `FOUND` result is accepted only after the coordinator verifies its plaintext against the target hash, even if its lease is stale. Use the event records below as evidence, and identify physical-device tests only when they were actually run on physical devices.\n\n")
                .append("**Global cancellation:** After verifying a match, the coordinator broadcasts `ABORT`. Workers set their shared cancellation flag, stop local hashing threads, and send `ABORT_ACK`. The coordinator logs its measured time from broadcast for each acknowledgement; compare every connected worker's time with the one-second requirement.\n\n")
                .append("### Recorded recovery and cancellation events\n\n");
        boolean any = false;
        for (String line : lines) {
            if (!"EVENT".equals(string(line, "type"))) continue;
            String event = string(line, "event");
            if (!event.contains(" failed (") && !event.contains("recoveredFrom=")
                    && !event.startsWith("ABORT_ACK") && !event.contains("ABORT broadcast")) continue;
            String start = starts.get(string(line, "runId"));
            String label = start == null ? "" : string(start, "label");
            report.append("- ").append(label.isBlank() ? string(line, "runId") : label)
                    .append(": ").append(event).append('\n');
            any = true;
        }
        if (!any) report.append("No recovery or cancellation events have been recorded yet.\n");
    }

    private static String searchConfiguration(String start) {
        return "L=" + number(start, "length") + ", alphabet=" + string(start, "charset")
                + ", chunkMin=" + number(start, "minChunkSize") + ", chunkMax=" + number(start, "maxChunkSize")
                + ", target=" + string(start, "targetHash");
    }

    private void writeCsv(String snapshot, String timestamp, double elapsed, String recordType) throws IOException {
        String row = csv(runId) + "," + csv(recordType) + "," + csv(classification) + "," + csv(label) + "," + csv(timestamp) + ","
                + csv(string(snapshot, "status")) + "," + elapsed + "," + bool(snapshot, "found") + ","
                + csv(string(snapshot, "foundPlaintext")) + "," + number(snapshot, "percentComplete") + ","
                + number(snapshot, "aggregateHashesPerSecond") + "," + number(snapshot, "workerCount") + ","
                + number(snapshot, "totalCores") + "," + number(snapshot, "activeChunks") + ","
                + number(snapshot, "completedChunks") + "," + number(snapshot, "chunkCount") + ","
                + number(snapshot, "assignmentCount") + "," + number(snapshot, "keyspaceSize") + ","
                + number(snapshot, "observedMinChunkSize") + "," + number(snapshot, "observedMaxChunkSize") + ","
                + maxObservedWorkers.get() + "," + maxObservedWorkerThreads.get() + "\n";
        append(CSV, row);
    }

    private static String classify(String hash, int length, String charset) {
        if (length != 5 || !"abcdefghijklmnopqrstuvwxyz0123456789".equals(charset)) return "Custom / Unclassified Run";
        return switch (hash.toLowerCase()) {
            case "ed968e840d10d2d313a870bc131a4e2c311d7ad09bdf32b3418147221f51a6e2" -> "Test 1 - Lower bound";
            case "4bb69746315810346f5e4262a0c4e3bc5ee6e609625c9afee2b32b9e06fbd75f" -> "Test 2 - Medium target and cancellation";
            case "fd5f56b40a79a385708428e7b32ab996a681080a166a2206e750eb4819186145" -> "Test 3 - Upper bound";
            case "0000000000000000000000000000000000000000000000000000000000000000" -> "Test 4 - Exhaustion / performance run";
            default -> "Custom / Unclassified Run";
        };
    }

    private static String coordinatorHardware() {
        Runtime runtime = Runtime.getRuntime();
        return "host=" + System.getenv().getOrDefault("COMPUTERNAME", "unknown") + "; os="
                + System.getProperty("os.name") + " " + System.getProperty("os.version") + "; arch="
                + System.getProperty("os.arch") + "; java=" + System.getProperty("java.version")
                + "; JVM-visible processors=" + runtime.availableProcessors() + "; max-memory-bytes=" + runtime.maxMemory();
    }

    private static String number(String json, String key) {
        Matcher matcher = Pattern.compile("\\\"" + key + "\\\"\\s*:\\s*(-?[0-9]+(?:\\.[0-9]+)?)").matcher(json);
        return matcher.find() ? matcher.group(1) : "0";
    }
    private static String string(String json, String key) {
        Matcher matcher = Pattern.compile("\\\"" + key + "\\\"\\s*:\\s*\\\"([^\\\"]*)\\\"").matcher(json);
        return matcher.find() ? matcher.group(1) : "";
    }
    private static String bool(String json, String key) {
        Matcher matcher = Pattern.compile("\\\"" + key + "\\\"\\s*:\\s*(true|false)").matcher(json);
        return matcher.find() ? matcher.group(1) : "false";
    }
    private static long eventNumber(String event, String key) {
        Matcher matcher = Pattern.compile("(?:^|[; ])" + key + "=(\\d+)").matcher(event);
        return matcher.find() ? Long.parseLong(matcher.group(1)) : 0;
    }
    private static String csv(String value) { return "\"" + value.replace("\"", "\"\"") + "\""; }
    private static String escape(String value) {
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
                    if (character < 0x20) escaped.append(String.format(java.util.Locale.ROOT, "\\u%04x", (int) character));
                    else escaped.append(character);
                }
            }
        }
        return escaped.toString();
    }
    private static synchronized void append(Path path, String text) throws IOException {
        Files.writeString(path, text, StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }
    private static void put(ZipOutputStream zip, String name, byte[] content) throws IOException {
        zip.putNextEntry(new ZipEntry(name)); zip.write(content); zip.closeEntry();
    }
}

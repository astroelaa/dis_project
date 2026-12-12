package coordinator;

import java.nio.file.Files;
import java.nio.file.Path;

/** Exports the coordinator's saved report history after a run has stopped. */
public final class ReportExport {
    private ReportExport() {}

    public static void main(String[] args) throws Exception {
        if (args.length < 1 || args.length > 2) {
            System.out.println("Usage: java -cp out coordinator.ReportExport <md|csv|jsonl|zip> [OUTPUT_FILE]");
            return;
        }
        String format = args[0].toLowerCase(java.util.Locale.ROOT);
        if (!java.util.List.of("md", "csv", "jsonl", "zip").contains(format)) {
            throw new IllegalArgumentException("Format must be md, csv, jsonl, or zip");
        }
        Path output = args.length == 2 ? Path.of(args[1]) : Path.of("distributed-search-evidence." + format);
        Files.write(output, RunRecorder.export(format));
        System.out.println("Saved report evidence to " + output.toAbsolutePath());
    }
}

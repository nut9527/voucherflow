package com.example.voucherflow;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import tools.jackson.databind.ObjectMapper;

/**
 * Check the running peer JVMs independently of window clock calibration and command-line intent.
 */
record CompilationScope(boolean verified, Map<String, Settings> peers) {
    private static final String HOT = "queued-hot-api.log";
    private static final Pattern SAMPLE = Pattern.compile("VF_LOAD_RESOURCES \\d+ (\\{.*})$");

    record Settings(Boolean tieredCompilation, Integer tieredStopAtLevel) {
        private static final Settings UNKNOWN = new Settings(null, null);
    }

    static void configureApi(List<String> command, boolean resultsOnly, boolean tier1) {
        if (tier1 && !resultsOnly) command.add(1, "-XX:TieredStopAtLevel=1");
    }

    static CompilationScope report(List<Path> logs, boolean tier1, ObjectMapper json)
            throws IOException {
        return report(logs, tier1, false, json);
    }

    static CompilationScope report(
            List<Path> logs, boolean tier1, boolean workerTier1, ObjectMapper json)
            throws IOException {
        return report(logs, tier1, workerTier1, false, json);
    }

    static CompilationScope report(
            List<Path> logs,
            boolean tier1,
            boolean workerTier1,
            boolean apiTier1,
            ObjectMapper json)
            throws IOException {
        var peers = new LinkedHashMap<String, Settings>();
        boolean valid = true;
        for (var log : logs) {
            String name = log.getFileName().toString();
            var settings = read(log, json);
            boolean limited =
                    tier1 && name.equals(HOT)
                            || workerTier1 && name.startsWith("queued-worker-")
                            || apiTier1 && name.endsWith("-api.log");
            int expected = limited ? 1 : 4;
            valid &=
                    peers.put(name, settings) == null
                            && new Settings(true, expected).equals(settings);
        }
        if (apiTier1)
            valid &=
                    peers.keySet()
                            .containsAll(List.of("queued-store-api.log", "queued-result-api.log"));
        return new CompilationScope(valid && peers.containsKey(HOT), peers);
    }

    // Both flags are process-wide startup options. Read the first snapshot even if calibration
    // failed.
    private static Settings read(Path path, ObjectMapper json) throws IOException {
        if (!Files.isRegularFile(path)) return Settings.UNKNOWN;
        try (var in = Files.newBufferedReader(path, StandardCharsets.ISO_8859_1)) {
            for (String line; (line = in.readLine()) != null; ) {
                var marker = SAMPLE.matcher(line);
                if (!marker.find()) continue;
                var metrics = json.readTree(marker.group(1));
                var enabled = metrics.path("tieredCompilation");
                var level = metrics.path("tieredStopAtLevel");
                if (!enabled.isBoolean() || !level.isIntegralNumber() || !level.canConvertToInt())
                    return Settings.UNKNOWN;
                return new Settings(enabled.asBoolean(), level.asInt());
            }
        }
        return Settings.UNKNOWN;
    }
}

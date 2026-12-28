package com.example.voucherflow;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.regex.Pattern;
import vfload.BatchIngressLogs;
import vfload.DispatchProbe;
import vfload.HotListenerProbe;
import vfload.InboxTimingProbe;
import vfload.IsolatedSessionRedis;
import vfload.LeaseTiming;
import vfload.SessionCommandProbe;
import vfload.WorkerTimingProbe;

/**
 * Installs test-only probes into external JVMs and aligns successful worker commits with API
 * receipts.
 */
record QueuedWorkerDiagnostics(Path probeJar) implements AutoCloseable {
    static QueuedWorkerDiagnostics prepare(Path directory) throws IOException {
        var jar = Files.createTempFile(directory, "worker-timing-", ".jar");
        try (var out = new JarOutputStream(Files.newOutputStream(jar))) {
            addClass(out, WorkerTimingProbe.class);
            addClass(out, InboxTimingProbe.class);
            addClass(out, BatchIngressLogs.class);
            addClass(out, DispatchProbe.class);
            addClass(out, IsolatedSessionRedis.class);
            addClass(out, SessionCommandProbe.class);
            addClass(out, HotListenerProbe.class);
            addClass(out, LeaseTiming.class);
            addClass(out, vfload.GatewayHttpPeer.class);
        } catch (IOException | RuntimeException e) {
            Files.deleteIfExists(jar);
            throw e;
        }
        return new QueuedWorkerDiagnostics(jar);
    }

    private static void addClass(JarOutputStream out, Class<?> type) throws IOException {
        String path = type.getName().replace('.', '/') + ".class";
        out.putNextEntry(new JarEntry(path));
        try (var in = type.getResourceAsStream("/" + path)) {
            if (in == null) throw new IOException("Missing worker probe class " + path);
            in.transferTo(out);
        }
        out.closeEntry();
        for (var member : type.getDeclaredClasses()) addClass(out, member);
    }

    void enable(ProcessBuilder worker, Path workerJar) {
        install(worker, workerJar, WorkerTimingProbe.class);
        worker.command().add("--logging.pattern.level=%5p %X{vfWorkerTiming}");
    }

    void enableInbox(ProcessBuilder api, Path jar) {
        install(api, jar, InboxTimingProbe.class);
    }

    private void install(ProcessBuilder peer, Path jar, Class<?> source) {
        var command = peer.command();
        int position = command.indexOf("-jar");
        command.subList(position, position + 2).clear();
        command.addAll(
                position,
                List.of(
                        "-Dvf.load.connectionAttribution="
                                + QueuedClaimLoadCheck.CONNECTION_ATTRIBUTION,
                        "-Dloader.path=" + probeJar.toAbsolutePath(),
                        "-cp",
                        jar.toString(),
                        "org.springframework.boot.loader.launch.PropertiesLauncher"));
        command.add("--spring.main.sources=" + source.getName());
    }

    @Override
    public void close() throws IOException {
        Files.deleteIfExists(probeJar);
    }

    private static class Bucket {
        int planned;
        int decisions;
        final Map<Integer, Integer> batchSizes = new TreeMap<>();
        final List<Long> receiptMs = new ArrayList<>();
        final List<Long> groupedWaitUs = new ArrayList<>(), pacingUs = new ArrayList<>();
        final List<Long> acquireUs = new ArrayList<>(),
                bodyUs = new ArrayList<>(),
                commitUs = new ArrayList<>(),
                txUs = new ArrayList<>();
        int activeMax, pendingMax;
    }

    static List<Map<String, Object>> timeline(
            List<Path> logs,
            long campaign,
            long startMs,
            List<QueuedClaimLoadCheck.Sample> hot,
            Map<Long, Long> polls,
            Set<Long> expectedUsers,
            int poolSize)
            throws IOException {
        return timeline(
                logs, campaign, startMs, hot, polls, expectedUsers, poolSize, new HashMap<>());
    }

    static List<Map<String, Object>> timeline(
            List<Path> logs,
            long campaign,
            long startMs,
            List<QueuedClaimLoadCheck.Sample> hot,
            Map<Long, Long> polls,
            Set<Long> expectedUsers,
            int poolSize,
            Map<Long, CommitBoundaryDiagnostics.CommitWindow> windows)
            throws IOException {
        var commitWindow = Pattern.compile("VF_COMMIT_US (\\d+) (\\d+)");
        var buckets = new TreeMap<Long, Bucket>();
        for (var sample : hot) {
            buckets.computeIfAbsent((sample.plannedMs() - startMs) / 1000, k -> new Bucket())
                    .planned++;
            if (sample.valid())
                buckets.computeIfAbsent((sample.responseMs() - startMs) / 1000, k -> new Bucket())
                        .receiptMs
                        .add(sample.responseMs() - sample.plannedMs());
        }
        polls.keySet().forEach(s -> buckets.computeIfAbsent(s, k -> new Bucket()));
        var marker =
                Pattern.compile(
                        "VF_TX_US (\\d+) (\\d+) (\\d+) (\\d+) (\\d+) (\\d+) TX_ID (\\d+).*?VF_CLAIM_COMMITTED "
                                + campaign
                                + " (\\d+) (\\d{13})$");
        var readyMarker =
                Pattern.compile(
                        "VF_CLAIM_WORKER_READY " + campaign + " \\d+ (\\d{13}) (\\d+) (\\d+)$");
        var capturedUsers = new HashSet<Long>();
        for (var log : logs) {
            var batchBuckets = new HashMap<Long, Bucket>();
            var batchSizes = new HashMap<Long, Integer>();
            try (var reader = Files.newBufferedReader(log, StandardCharsets.ISO_8859_1)) {
                String line;
                while ((line = reader.readLine()) != null) {
                    var ready = readyMarker.matcher(line);
                    if (ready.find()) {
                        long second = (Long.parseLong(ready.group(1)) - startMs) / 1000;
                        var bucket = buckets.computeIfAbsent(second, k -> new Bucket());
                        bucket.groupedWaitUs.add(Long.parseLong(ready.group(2)));
                        bucket.pacingUs.add(Long.parseLong(ready.group(3)));
                        continue;
                    }
                    var match = marker.matcher(line);
                    if (!match.find()) continue;
                    long user = Long.parseLong(match.group(8));
                    if (!capturedUsers.add(user))
                        throw new IllegalStateException(
                                "Duplicate worker timing for campaign "
                                        + campaign
                                        + ", user "
                                        + user
                                        + " in "
                                        + log.getFileName());
                    long epochMs = Long.parseLong(match.group(9));
                    var window = commitWindow.matcher(line);
                    if (window.find())
                        windows.put(
                                user,
                                new CommitBoundaryDiagnostics.CommitWindow(
                                        Long.parseLong(window.group(1)),
                                        Long.parseLong(window.group(2))));
                    var bucket =
                            buckets.computeIfAbsent((epochMs - startMs) / 1000, k -> new Bucket());
                    bucket.decisions++;
                    long transaction = Long.parseLong(match.group(7));
                    batchSizes.merge(transaction, 1, Integer::sum);
                    if (batchBuckets.putIfAbsent(transaction, bucket) != null) continue;
                    bucket.acquireUs.add(Long.parseLong(match.group(1)));
                    bucket.bodyUs.add(Long.parseLong(match.group(2)));
                    bucket.commitUs.add(Long.parseLong(match.group(3)));
                    bucket.txUs.add(Long.parseLong(match.group(4)));
                    bucket.activeMax = Math.max(bucket.activeMax, Integer.parseInt(match.group(5)));
                    bucket.pendingMax =
                            Math.max(bucket.pendingMax, Integer.parseInt(match.group(6)));
                }
            }
            batchSizes.forEach(
                    (id, size) -> batchBuckets.get(id).batchSizes.merge(size, 1, Integer::sum));
        }
        if (!capturedUsers.equals(expectedUsers)) {
            long missing =
                    expectedUsers.stream().filter(user -> !capturedUsers.contains(user)).count();
            long unexpected =
                    capturedUsers.stream().filter(user -> !expectedUsers.contains(user)).count();
            throw new IllegalStateException(
                    "Incomplete worker timing coverage for campaign "
                            + campaign
                            + ": "
                            + expectedUsers.size()
                            + " MySQL decisions, "
                            + capturedUsers.size()
                            + " timed users, "
                            + missing
                            + " missing, "
                            + unexpected
                            + " unexpected. Check "
                            + logs);
        }
        var rows = new ArrayList<Map<String, Object>>();
        for (long second = 0; !buckets.isEmpty() && second <= buckets.lastKey(); second++) {
            var bucket = buckets.getOrDefault(second, new Bucket());
            var row = new LinkedHashMap<String, Object>();
            row.put("secondFromRoundStart", second);
            row.put("queuedPlanned", bucket.planned);
            row.put("queuedAcceptedReceipts", bucket.receiptMs.size());
            row.put("planToAcceptedReceiptP95Ms", p95(bucket.receiptMs));
            row.put("statusPollRequests", polls.getOrDefault(second, 0L));
            row.put("newDecisionsCommitted", bucket.decisions);
            row.put("committedTransactionsByBatchSize", bucket.batchSizes);
            row.put("workerReadyDeliveries", bucket.pacingUs.size());
            row.put("workerDecodedToPacingP95Us", p95(bucket.groupedWaitUs));
            row.put("workerPacingWaitP95Us", p95(bucket.pacingUs));
            row.put("workerGetConnectionP95Us", p95(bucket.acquireUs));
            row.put("workerAfterBeginToBeforeCommitP95Us", p95(bucket.bodyUs));
            row.put("workerBeforeToAfterCommitP95Us", p95(bucket.commitUs));
            row.put("workerBeforeBeginToAfterCommitP95Us", p95(bucket.txUs));
            row.put(
                    "maxActiveBeforeCheckoutAnyWorker",
                    bucket.txUs.isEmpty() ? null : bucket.activeMax);
            row.put(
                    "maxWaitingBeforeCheckoutAnyWorker",
                    bucket.txUs.isEmpty() ? null : bucket.pendingMax);
            row.put("workerPoolSizePerJvm", poolSize);
            rows.add(row);
        }
        return rows;
    }

    private static Long p95(List<Long> samples) {
        if (samples.isEmpty()) return null;
        Collections.sort(samples);
        return samples.get((int) Math.ceil(samples.size() * .95) - 1);
    }
}

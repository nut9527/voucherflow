package com.example.voucherflow;

import com.github.dockerjava.api.DockerClient;
import com.github.dockerjava.api.async.ResultCallback;
import com.github.dockerjava.api.model.Container;
import com.github.dockerjava.api.model.Frame;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.testcontainers.DockerClientFactory;

/**
 * One Compose project per measured round. The fixture owns the external network and its main
 * database.
 */
final class DeployedPeers implements AutoCloseable {
    private static final String PROJECT = "com.docker.compose.project";
    private static final String SERVICE = "com.docker.compose.service";
    private static final String NUMBER = "com.docker.compose.container-number";
    private static final String WORKER = "claim-inbox-worker";

    private final DockerClient docker = DockerClientFactory.instance().client();
    private final String project = "vf-claim-bench-" + UUID.randomUUID();
    private final Map<String, String> env;
    private final List<String> files;
    private final Path emptyEnv;
    private final Set<String> ids = new HashSet<>();
    private final List<Log> logs = new ArrayList<>();
    private Map<String, Object> evidence;
    private boolean sqlAdmissionVerified;

    boolean sqlAdmissionVerified() {
        return sqlAdmissionVerified;
    }

    private int hotPort, storePort, supplierDbPort, gatewayPort, resultPort;
    private Process hostGateway;
    private boolean closed;

    private DeployedPeers(Map<String, String> env, Path directory) throws IOException {
        this.env = Map.copyOf(env);
        var overlays =
                new ArrayList<>(
                        List.of(
                                "compose.yaml",
                                "deploy/compose.container.yaml",
                                "deploy/compose.claim-default.yaml"));
        if (Boolean.parseBoolean(env.get("VF_BENCH_LEGACY")))
            overlays.add("deploy/compose.claim-legacy.yaml");
        overlays.add("deploy/bench/compose.claim-bench.yaml");
        if (nginxGateway()) overlays.add("deploy/bench/compose.claim-nginx-bench.yaml");
        if (separateResults()) overlays.add("deploy/bench/compose.claim-result-bench.yaml");
        if (env.containsKey("VF_BENCH_WORKER_TIER_1"))
            overlays.add("deploy/bench/compose.claim-worker-tier1-bench.yaml");
        if (env.containsKey("VF_BENCH_API_TIER_1"))
            overlays.add("deploy/bench/compose.claim-api-tier1-bench.yaml");
        files = List.copyOf(overlays);
        emptyEnv = Files.createTempFile(directory, "compose-empty-", ".env");
    }

    static DeployedPeers start(
            Map<String, String> env, List<Path> workerLogs, Path hotApiLog, Path storeApiLog)
            throws Exception {
        var peers = new DeployedPeers(env, hotApiLog.toAbsolutePath().getParent());
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(190);
        try {
            peers.compose(
                    100,
                    "up",
                    "-d",
                    "--no-build",
                    "--no-deps",
                    "--pull",
                    "never",
                    "--wait",
                    "--wait-timeout",
                    "90",
                    "supplier-db");
            if (Boolean.parseBoolean(env.get("VF_BENCH_LEGACY"))) {
                // Match the staged rollback in app.ps1, keeping the same Redis timeouts.
                peers.compose(
                        130,
                        "up",
                        "-d",
                        "--no-build",
                        "--no-deps",
                        "--pull",
                        "never",
                        "--wait",
                        "--wait-timeout",
                        "120",
                        "supplier",
                        "app");
                peers.compose(
                        55,
                        "up",
                        "-d",
                        "--no-build",
                        "--no-deps",
                        "--pull",
                        "never",
                        "claim-hot-api",
                        WORKER);
            } else {
                peers.compose(
                        55,
                        "up",
                        "-d",
                        "--no-build",
                        "--no-deps",
                        "--pull",
                        "never",
                        "supplier",
                        "app",
                        "claim-hot-api",
                        WORKER);
            }
            if (peers.separateResults())
                peers.compose(
                        55,
                        "up",
                        "-d",
                        "--no-build",
                        "--no-deps",
                        "--pull",
                        "never",
                        "claim-result-api");
            if (env.containsKey("VF_BENCH_ROUTING") && !peers.nativeGateway()) {
                peers.compose(
                        55, "up", "-d", "--no-build", "--no-deps", "--pull", "never", "gateway");
            }
            peers.attach(workerLogs, hotApiLog, storeApiLog);
            peers.awaitReady(deadline);
            if (peers.nativeGateway())
                peers.startHostGateway(storeApiLog.resolveSibling("queued-gateway.log"));
            return peers;
        } catch (Exception | Error failure) {
            try {
                peers.close();
            } catch (Exception cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private void compose(int seconds, String... args) throws Exception {
        var command =
                new ArrayList<>(
                        List.of(
                                "docker",
                                "compose",
                                "--env-file",
                                emptyEnv.toString(),
                                "-p",
                                project));
        for (String file : files) command.addAll(List.of("-f", file));
        command.addAll(List.of("--profile", "linux"));
        command.addAll(List.of(args));
        var builder = new ProcessBuilder(command);
        builder.environment()
                .keySet()
                .removeIf(k -> k.startsWith("VF_") || k.startsWith("COMPOSE_"));
        builder.environment().putAll(env);
        // Never echo Compose interpolation errors, rendered configuration or container environment.
        var process =
                builder.redirectErrorStream(true)
                        .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                        .start();
        try {
            if (!process.waitFor(seconds, TimeUnit.SECONDS)) {
                throw new IOException("Compose " + args[0] + " timed out for " + project);
            }
            if (process.exitValue() != 0) {
                throw new IOException(
                        "Compose "
                                + args[0]
                                + " failed for "
                                + project
                                + " (exit "
                                + process.exitValue()
                                + ")");
            }
        } finally {
            if (process.isAlive()) {
                process.descendants().forEach(ProcessHandle::destroyForcibly);
                process.destroyForcibly().waitFor(5, TimeUnit.SECONDS);
            }
        }
    }

    private List<Container> containers() {
        return docker.listContainersCmd()
                .withShowAll(true)
                .withLabelFilter(Map.of(PROJECT, project))
                .exec();
    }

    private void attach(List<Path> workerLogs, Path hotLog, Path storeLog) throws Exception {
        var all = containers();
        var workers = service(all, WORKER, workerLogs.size());
        var app = service(all, "app", 1).getFirst();
        var hot = service(all, "claim-hot-api", 1).getFirst();
        sqlAdmissionVerified = matchesSqlAdmission(hot) && matchesSqlAdmission(app);
        var supplier = service(all, "supplier", 1).getFirst();
        var db = service(all, "supplier-db", 1).getFirst();
        boolean routing = env.containsKey("VF_BENCH_ROUTING") && !nativeGateway();
        if (all.size() != workers.size() + (routing ? 5 : 4) + (separateResults() ? 1 : 0)
                || workers.isEmpty()) {
            throw new IOException("Unexpected Compose service count");
        }
        for (var container : all) ids.add(container.getId());
        String tag = env.get("VF_BENCH_IMAGE");
        String image = docker.inspectImageCmd(tag).exec().getId();
        String supplierImage = docker.inspectImageCmd(tag + "-supplier").exec().getId();
        if (!image.equals(app.getImageId())
                || !image.equals(hot.getImageId())
                || workers.stream().anyMatch(c -> !image.equals(c.getImageId()))
                || !supplierImage.equals(supplier.getImageId())) {
            throw new IOException(
                    "Running API, Worker or supplier image differs from the requested benchmark image");
        }
        evidence =
                new java.util.TreeMap<>(
                        Map.of(
                                "imageId",
                                image,
                                "supplierImageId",
                                supplierImage,
                                "supplierDbImageId",
                                db.getImageId(),
                                "replicas",
                                workers.size(),
                                "composeFiles",
                                files));
        if (separateResults()) {
            var results = service(all, "claim-result-api", 1).getFirst();
            if (!image.equals(results.getImageId()))
                throw new IOException("Result API image mismatch");
            resultPort = localPort(results, 8080);
            follow(results, hotLog.resolveSibling("queued-result-api.log"), "VF_FLOW_READY ");
            evidence.put("resultImageId", results.getImageId());
            evidence.put(
                    "resultOverlaySha256",
                    digest(Path.of("deploy/bench/compose.claim-result-bench.yaml")));
            if (env.containsKey("VF_BENCH_WORKER_TIER_1"))
                evidence.put(
                        "workerTierOverlaySha256",
                        digest(Path.of("deploy/bench/compose.claim-worker-tier1-bench.yaml")));
            if (env.containsKey("VF_BENCH_API_TIER_1"))
                evidence.put(
                        "apiTierOverlaySha256",
                        digest(Path.of("deploy/bench/compose.claim-api-tier1-bench.yaml")));
        }
        if (routing) {
            var gateway = service(all, "gateway", 1).getFirst();
            follow(
                    gateway,
                    storeLog.resolveSibling("queued-gateway.log"),
                    nginxGateway() ? "start worker process" : "VF_GATEWAY_READY");
            gatewayPort = localPort(gateway, 8080);
            evidence.put("gatewayImageId", gateway.getImageId());
            if (nginxGateway())
                evidence.put(
                        "lookupSha256",
                        digest(
                                Path.of(
                                        separateResults()
                                                ? "deploy/gateway/lookup-recovery.inc"
                                                : "deploy/gateway/lookup-hot.inc")));
            evidence.put(
                    "gatewayScriptSha256",
                    digest(
                            Path.of(
                                    nginxGateway()
                                            ? "deploy/gateway/nginx-bench.conf"
                                            : "deploy/gateway/server.mjs")));
        }
        for (int i = 0; i < workers.size(); i++)
            follow(workers.get(i), workerLogs.get(i), "VF_FLOW_READY ");
        follow(hot, hotLog, "VF_FLOW_READY ");
        follow(app, storeLog, "VF_FLOW_READY ");
        follow(
                supplier,
                storeLog.resolveSibling("queued-supplier.log"),
                "Started SupplierApplication");
        hotPort = localPort(hot, 8080);
        storePort = localPort(app, 8080);
        supplierDbPort = localPort(db, 3306);
    }

    private static List<Container> service(List<Container> all, String name, int expected)
            throws IOException {
        var result =
                all.stream()
                        .filter(c -> name.equals(c.getLabels().get(SERVICE)))
                        .sorted(
                                Comparator.comparingInt(
                                        c -> Integer.parseInt(c.getLabels().get(NUMBER))))
                        .toList();
        if (result.size() != expected)
            throw new IOException("Missing or extra Compose replicas for " + name);
        for (int i = 0; i < expected; i++) {
            if (!Integer.toString(i + 1).equals(result.get(i).getLabels().get(NUMBER))) {
                throw new IOException("Unexpected replica number for " + name);
            }
        }
        return result;
    }

    // Docker Desktop 的盘符会导致 docker-java 反序列化挂载失败。只让 CLI 返回这两项配置。
    private boolean matchesSqlAdmission(Container container)
            throws IOException, InterruptedException {
        String format =
                "{{range .Config.Env}}{{$key := index (split . `=`) 0}}"
                        + "{{if or (eq $key `VOUCHERFLOW_SQLADMISSION_MODE`) (eq $key `VOUCHERFLOW_SQLADMISSION_FEEDBACKPOLICY`)}}"
                        + "{{println .}}{{end}}{{end}}";
        var process =
                new ProcessBuilder("docker", "inspect", "--format", format, container.getId())
                        .redirectError(ProcessBuilder.Redirect.DISCARD)
                        .start();
        try (var input = process.inputReader(StandardCharsets.UTF_8)) {
            if (!process.waitFor(10, TimeUnit.SECONDS) || process.exitValue() != 0) {
                throw new IOException("Could not verify SQL admission settings");
            }
            var values = input.lines().filter(line -> !line.isBlank()).toList();
            return values.size() == 2
                    && values.contains(
                            "VOUCHERFLOW_SQLADMISSION_MODE=" + env.get("VF_SQL_ADMISSION_MODE"))
                    && values.contains(
                            "VOUCHERFLOW_SQLADMISSION_FEEDBACKPOLICY="
                                    + env.get("VF_SQL_FEEDBACK_POLICY"));
        } finally {
            if (process.isAlive()) process.destroyForcibly();
        }
    }

    private int localPort(Container container, int port) throws IOException {
        // Inspect also deserializes bind mounts, which misparses drive letters on Docker Desktop.
        var bindings =
                java.util.Arrays.stream(container.getPorts())
                        .filter(p -> p.getPrivatePort() == port && p.getPublicPort() != null)
                        .toList();
        if (bindings.size() != 1 || !"127.0.0.1".equals(bindings.getFirst().getIp())) {
            throw new IOException(
                    "Missing exclusive loopback binding for " + container.getLabels().get(SERVICE));
        }
        return bindings.getFirst().getPublicPort();
    }

    private void follow(Container container, Path path, String marker) throws IOException {
        var log = new Log(path, marker);
        logs.add(log);
        docker.logContainerCmd(container.getId())
                .withStdOut(true)
                .withStdErr(true)
                .withTimestamps(false)
                .withTailAll()
                .withFollowStream(true)
                .exec(log);
    }

    private void awaitReady(long deadline) throws Exception {
        while (System.nanoTime() < deadline) {
            for (var log : logs) {
                if (log.failed) throw new IOException("Compose log stream failed for " + log.name);
            }
            boolean ready = logs.stream().allMatch(l -> l.ready);
            for (var container : containers()) {
                if (!"running".equals(container.getState())) {
                    throw new IOException(
                            "Compose peer stopped: " + container.getLabels().get(SERVICE));
                }
                if (!"supplier".equals(container.getLabels().get(SERVICE))) {
                    ready &= container.getStatus().contains("(healthy)");
                }
            }
            if (ready && running()) return;
            Thread.sleep(500);
        }
        throw new IOException(
                "Compose readiness timed out, pending logs "
                        + logs.stream().filter(l -> !l.ready).map(l -> l.name).toList());
    }

    int hotPort() {
        return hotPort;
    }

    private boolean nativeGateway() {
        return "native".equals(env.get("VF_BENCH_GATEWAY_PATH"));
    }

    boolean nginxGateway() {
        return "nginx".equals(env.get("VF_BENCH_GATEWAY_ENGINE"));
    }

    boolean separateResults() {
        return env.containsKey("VF_BENCH_SEPARATE_RESULTS");
    }

    int resultPort() {
        return resultPort;
    }

    private void startHostGateway(Path log) throws Exception {
        var launcher = Path.of("deploy/gateway/host.mjs");
        var process =
                new ProcessBuilder(
                        "node",
                        launcher.toString(),
                        "--bench",
                        Integer.toString(storePort),
                        Integer.toString(hotPort));
        hostGateway = process.redirectErrorStream(true).redirectOutput(log.toFile()).start();
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (hostGateway.isAlive() && System.nanoTime() < until) {
            for (String line : Files.readAllLines(log)) {
                if (!line.startsWith("VF_HOST_GATEWAY_READY ")) continue;
                gatewayPort = Integer.parseInt(line.substring(line.lastIndexOf(' ') + 1));
                evidence.put("gatewayScriptSha256", digest(Path.of("deploy/gateway/server.mjs")));
                evidence.put("hostLauncherSha256", digest(launcher));
                return;
            }
            Thread.sleep(100);
        }
        throw new IOException("Host gateway failed to bind its isolated port");
    }

    private static String digest(Path file) throws Exception {
        return java.util.HexFormat.of()
                .formatHex(
                        java.security.MessageDigest.getInstance("SHA-256")
                                .digest(Files.readAllBytes(file)));
    }

    int gatewayPort() {
        return gatewayPort;
    }

    GatewayHttpTransport openGatewayClient(String path, Path jar, String engine) throws Exception {
        if (gatewayPort == 0 || !"gateway".equals(env.get("VF_BENCH_ROUTING")))
            throw new IllegalStateException("HTTP peer requires the isolated gateway");
        if ("node".equals(engine))
            evidence.put(
                    "gatewayClientScriptSha256", digest(Path.of("scripts/p0/socket-peer.mjs")));
        else evidence.put("gatewayClientProbeSha256", digest(jar));
        return GatewayHttpTransport.start(
                nativeGateway() ? "host" : path,
                jar,
                env.get("VF_BENCH_IMAGE"),
                env.get("VF_BENCH_NETWORK"),
                gatewayPort,
                engine);
    }

    void stopHotForRecoveryCheck() throws Exception {
        if (gatewayPort == 0 || !env.get("VF_BENCH_ROUTING").equals("gateway"))
            throw new IllegalStateException(
                    "Fault injection requires the isolated gateway experiment");
        compose(45, "stop", "--timeout", "10", "claim-hot-api");
    }

    // Only the three replicas attached to this disposable project may be faulted.
    private List<Container> exerciseWorkers() throws IOException {
        var workers = service(containers(), WORKER, 3);
        if (!separateResults()
                || gatewayPort == 0
                || workers.stream().anyMatch(c -> !ids.contains(c.getId())))
            throw new IOException("Expected this exercise's isolated workers");
        return workers;
    }

    void pauseWorkers() throws Exception {
        exerciseWorkers();
        compose(20, "pause", WORKER);
        if (exerciseWorkers().stream().anyMatch(c -> !"paused".equals(c.getState())))
            throw new IOException("Not all workers paused");
    }

    void resumePausedWorkers() throws Exception {
        if (exerciseWorkers().stream().anyMatch(c -> "paused".equals(c.getState())))
            compose(20, "unpause", WORKER);
    }

    void killWorkers() throws Exception {
        exerciseWorkers();
        compose(20, "kill", "-s", "SIGKILL", WORKER);
        if (exerciseWorkers().stream()
                .anyMatch(c -> !"exited".equals(c.getState()) || !c.getStatus().contains("(137)")))
            throw new IOException("Expected three SIGKILL exits");
    }

    void startWorkers() throws Exception {
        exerciseWorkers();
        compose(30, "start", WORKER);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
        while (System.nanoTime() < deadline) {
            if (exerciseWorkers().stream()
                    .allMatch(
                            c ->
                                    "running".equals(c.getState())
                                            && c.getStatus().contains("(healthy)"))) return;
            Thread.sleep(500);
        }
        throw new IOException("Workers failed readiness after restart");
    }

    void stopResultsForRecoveryCheck() throws Exception {
        if (!separateResults() || gatewayPort == 0)
            throw new IllegalStateException("No isolated result API");
        compose(45, "stop", "--timeout", "10", "claim-result-api");
    }

    int storePort() {
        return storePort;
    }

    int supplierDbPort() {
        return supplierDbPort;
    }

    Map<String, Object> evidence() {
        return evidence;
    }

    boolean running() {
        if (closed || logs.stream().anyMatch(l -> l.failed)) return false;
        if (hostGateway != null && !hostGateway.isAlive()) return false;
        var all = containers();
        return all.size() == ids.size()
                && all.stream()
                        .allMatch(c -> ids.contains(c.getId()) && "running".equals(c.getState()));
    }

    @Override
    public void close() throws Exception {
        if (closed) return;
        closed = true;
        try {
            try {
                if (hostGateway != null) {
                    hostGateway.getOutputStream().close();
                    if (!hostGateway.waitFor(15, TimeUnit.SECONDS)) hostGateway.destroyForcibly();
                }
            } finally {
                compose(70, "down", "--volumes", "--timeout", "10");
            }
            if (!containers().isEmpty())
                throw new IOException("Compose peers still running for " + project);
        } finally {
            IOException problem = null;
            for (var log : logs) {
                try {
                    log.close();
                } catch (IOException ex) {
                    problem = ex;
                }
            }
            Files.deleteIfExists(emptyEnv);
            if (problem != null) throw problem;
        }
    }

    /** Raw, unprefixed Docker frames, including startup output emitted before the CLI returned. */
    private static final class Log extends ResultCallback.Adapter<Frame> {
        private final OutputStream output;
        private final String name;
        private final String marker;
        private String tail = "";
        private volatile boolean ready;
        private volatile boolean failed;

        Log(Path path, String marker) throws IOException {
            this.marker = marker;
            this.name = path.getFileName().toString();
            this.output =
                    Files.newOutputStream(
                            path, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
        }

        @Override
        public void onNext(Frame frame) {
            try {
                output.write(frame.getPayload());
                if (!ready) {
                    String text =
                            tail + new String(frame.getPayload(), StandardCharsets.ISO_8859_1);
                    ready = text.contains(marker);
                    tail = text.substring(Math.max(0, text.length() - marker.length()));
                }
            } catch (IOException ex) {
                failed = true;
            }
        }

        @Override
        public void onError(Throwable failure) {
            failed = true;
        }

        @Override
        public void onComplete() {
            failed = true;
            super.onComplete();
        }

        @Override
        public void close() throws IOException {
            try {
                super.close();
            } finally {
                output.close();
            }
        }
    }
}

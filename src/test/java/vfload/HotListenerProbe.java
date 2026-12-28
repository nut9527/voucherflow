package vfload;

import jakarta.annotation.PreDestroy;
import java.io.BufferedReader;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.ObjectWriter;
import tools.jackson.databind.SerializationFeature;

/** Test-only probe of this hot API's own loopback listener. No HTTP requests or payloads. */
public final class HotListenerProbe implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(HotListenerProbe.class);
    private static final Set<String> COUNTERS =
            Set.of(
                    "ListenOverflows",
                    "ListenDrops",
                    "TCPReqQFullDrop",
                    "TCPReqQFullDoCookies",
                    "SyncookiesSent");
    private final ObjectWriter json;
    private final ScheduledExecutorService sampler =
            Executors.newSingleThreadScheduledExecutor(
                    Thread.ofPlatform().daemon().name("vf-load-listener").factory());

    public HotListenerProbe(ObjectMapper mapper) {
        json = mapper.writer().without(SerializationFeature.INDENT_OUTPUT);
    }

    @EventListener
    void start(ApplicationReadyEvent ready) {
        int port =
                ready.getApplicationContext()
                        .getEnvironment()
                        .getProperty("local.server.port", Integer.class, 0);
        if (port <= 0) return;
        var endpoint = new InetSocketAddress("127.0.0.1", port);
        sampler.scheduleWithFixedDelay(() -> sample(endpoint), 0, 500, TimeUnit.MILLISECONDS);
    }

    private void sample(InetSocketAddress endpoint) {
        long start = System.nanoTime();
        try {
            var data = new LinkedHashMap<String, Object>();
            // Snapshot the listener before connecting, so this probe does not itself occupy the
            // measured slot.
            data.put("kernelEpochMs", System.currentTimeMillis());
            readKernel(data, endpoint.getPort());
            long epochMs = System.currentTimeMillis();
            long before = System.nanoTime();
            try (var socket = new Socket()) {
                socket.connect(endpoint, 1_000);
                data.put("connectMs", (System.nanoTime() - before) / 1_000_000.0);
            } catch (IOException | RuntimeException error) {
                if (!data.containsKey("connectMs")) {
                    data.put("connectMs", (System.nanoTime() - before) / 1_000_000.0);
                    data.put("failure", classify(error));
                }
            }
            data.put("sampleCostMs", (System.nanoTime() - start) / 1_000_000.0);
            log.info("VF_HOT_LISTENER {} {}", epochMs, json.writeValueAsString(data));
        } catch (RuntimeException ex) {
            // One bad observation must not disable future samples or expose connection details.
            log.warn("Hot listener observation unavailable");
        }
    }

    static String classify(Exception error) {
        String msg = String.valueOf(error.getMessage()).toLowerCase(Locale.ROOT);
        if (error instanceof SocketTimeoutException || msg.contains("timed out")) return "TIMEOUT";
        if (msg.contains("refused") || msg.contains("拒绝")) return "REFUSED";
        if (msg.contains("reset") || msg.contains("重置")) return "RESET";
        return error instanceof IOException ? "IO_ERROR" : "UNAVAILABLE";
    }

    private static void readKernel(Map<String, Object> data, int port) {
        try (var reader = Files.newBufferedReader(Path.of("/proc/net/netstat"))) {
            data.putAll(counters(reader));
        } catch (IOException | SecurityException ignored) {
            // Network namespace counters may be unavailable. Missing fields are never converted to
            // zero.
        }
        // A dual-stack Java wildcard listener can appear in tcp6 even for IPv4 connections.
        for (String table : new String[] {"tcp6", "tcp"}) {
            try (var reader = Files.newBufferedReader(Path.of("/proc/net", table))) {
                Long queue = listenQueue(reader, port);
                if (queue != null) {
                    data.put("listenRxQueue", queue);
                    return;
                }
            } catch (IOException | SecurityException ignored) {
                // The other address family may still be visible.
            }
        }
    }

    static Map<String, Long> counters(BufferedReader reader) throws IOException {
        for (String header; (header = reader.readLine()) != null; ) {
            if (!header.startsWith("TcpExt:")) continue;
            String values = reader.readLine();
            if (values == null || !values.startsWith("TcpExt:")) break;
            String[] keys = header.trim().split("\\s+"), numbers = values.trim().split("\\s+");
            if (keys.length != numbers.length) break;
            var result = new LinkedHashMap<String, Long>();
            for (int i = 1; i < keys.length; i++) {
                if (!COUNTERS.contains(keys[i])) continue;
                try {
                    long value = Long.parseLong(numbers[i]);
                    if (value >= 0) result.put(keys[i], value);
                } catch (NumberFormatException ignored) {
                    // Retain the other usable counters.
                }
            }
            return result;
        }
        return Map.of();
    }

    static Long listenQueue(BufferedReader reader, int port) throws IOException {
        for (String line; (line = reader.readLine()) != null; ) {
            String[] fields = line.trim().split("\\s+", 6);
            if (fields.length < 5 || !fields[0].endsWith(":")) continue;
            // Linux emits listening sockets before established connections. Avoid walking a busy
            // connection table.
            if (!"0A".equalsIgnoreCase(fields[3])) break;
            int address = fields[1].lastIndexOf(':'), queue = fields[4].indexOf(':');
            if (address < 0 || queue < 0) continue;
            try {
                if (Integer.parseInt(fields[1].substring(address + 1), 16) == port)
                    return Integer.toUnsignedLong(
                            Integer.parseUnsignedInt(fields[4].substring(queue + 1), 16));
            } catch (NumberFormatException ignored) {
                // Skip malformed rows, never retain raw socket data.
            }
        }
        return null;
    }

    @Override
    @PreDestroy
    public void close() {
        sampler.shutdownNow();
        sampler.close();
    }
}

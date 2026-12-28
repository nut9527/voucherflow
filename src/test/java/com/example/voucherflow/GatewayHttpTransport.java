package com.example.voucherflow;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * Identical HTTP/1.1 client on either side of Docker's port mapping. Only ephemeral test data
 * crosses stdio.
 */
final class GatewayHttpTransport implements AutoCloseable {
    record Reply(long sent, long received, int status, HttpHeaders headers, byte[] body) {
        // 网关错误页仍有 HTTP 状态，不能混入完全没有响应的网络故障。
        JsonNode storeBody(ObjectMapper json) {
            try {
                var parsed = json.readTree(body);
                if (parsed != null && parsed.isObject()) return parsed;
            } catch (JacksonException ignored) {
                // 不记录正文，避免把券码或错误页带入报告。
            }
            return json.createObjectNode().put("code", "INVALID_BODY");
        }
    }

    private record Call(int id, int pool, HttpRequest request, byte[] body) {}

    private final Process process;
    private final AtomicInteger ids = new AtomicInteger();
    private final ArrayBlockingQueue<Call> outgoing = new ArrayBlockingQueue<>(8192);
    private final Map<Integer, CompletableFuture<Reply>> pending = new ConcurrentHashMap<>();
    private final CompletableFuture<Void> ready = new CompletableFuture<>();
    private final Thread writer;

    static GatewayHttpTransport start(String path, Path jar, String image, String network, int port)
            throws Exception {
        return start(path, jar, image, network, port, "java");
    }

    static GatewayHttpTransport start(
            String path, Path jar, String image, String network, int port, String engine)
            throws Exception {
        boolean bridge = "bridge".equals(path);
        boolean node = "node".equals(engine);
        if (!node && !"java".equals(engine))
            throw new IllegalArgumentException("Unexpected HTTP engine");
        var probe = node ? Path.of("scripts/p0/socket-peer.mjs") : jar;
        var mount = node ? "/client.mjs" : "/client.jar";
        var args = new ArrayList<String>();
        if (bridge) {
            args.addAll(
                    List.of(
                            "docker",
                            "run",
                            "--rm",
                            "--pull",
                            "never",
                            "-i",
                            "--read-only",
                            "--network",
                            network,
                            "--log-driver",
                            "none",
                            "--mount",
                            "type=bind,source="
                                    + probe.toAbsolutePath()
                                    + ",target="
                                    + mount
                                    + ",readonly",
                            "--entrypoint",
                            node ? "node" : "java",
                            node ? "public.ecr.aws/docker/library/node:22.14.0-alpine" : image));
        } else {
            if (!"host".equals(path)) throw new IllegalArgumentException("Unexpected gateway path");
            args.add(
                    node
                            ? System.getenv().getOrDefault("VF_P0_NODE", "node")
                            : Path.of(System.getProperty("java.home"), "bin", "java").toString());
        }
        if (node) args.add(bridge ? mount : probe.toString());
        else
            args.addAll(
                    List.of(
                            "-XX:-UsePerfData",
                            "-Xms256m",
                            "-Xmx1g",
                            "-XX:ActiveProcessorCount=8",
                            "-Djdk.httpclient.keepalive.timeout=90",
                            "-cp",
                            bridge ? mount : jar.toString(),
                            "vfload.GatewayHttpPeer"));
        args.add(bridge ? "http://gateway:8080" : "http://127.0.0.1:" + port);
        var client =
                new GatewayHttpTransport(
                        new ProcessBuilder(args)
                                .redirectError(ProcessBuilder.Redirect.INHERIT)
                                .start());
        try {
            client.ready.get(25, TimeUnit.SECONDS);
            return client;
        } catch (Exception failure) {
            client.close();
            throw failure;
        }
    }

    private GatewayHttpTransport(Process process) {
        this.process = process;
        writer = Thread.ofPlatform().daemon().name("gateway-client-out").start(this::write);
        Thread.ofPlatform().daemon().name("gateway-client-in").start(this::read);
    }

    Reply send(HttpRequest request, boolean result) throws Exception {
        return send(request, result ? 1 : 0);
    }

    String prepareClaims() throws Exception {
        var request =
                HttpRequest.newBuilder(java.net.URI.create("http://127.0.0.1/hot/p0-warm")).build();
        var reply = send(request, 4);
        if (reply.status() != 200 || reply.headers().firstValueAsLong("x-p0-warm").orElse(0) != 256)
            throw new IOException("Failed to pre-open 256 measured claim sockets");
        return reply.headers().firstValue("x-p0-runtime").orElseThrow();
    }

    Reply sendClaim(HttpRequest request, boolean fresh) throws Exception {
        return send(request, fresh ? 3 : 2);
    }

    private Reply send(HttpRequest request, int pool) throws Exception {
        int id = ids.incrementAndGet();
        var reply = new CompletableFuture<Reply>();
        pending.put(id, reply);
        try {
            if (!process.isAlive() || !outgoing.offer(new Call(id, pool, request, body(request))))
                throw new IOException("Gateway HTTP peer unavailable");
            return reply.get(16, TimeUnit.SECONDS);
        } finally {
            pending.remove(id);
        }
    }

    private static byte[] body(HttpRequest request) throws Exception {
        var publisher = request.bodyPublisher().orElse(null);
        if (publisher == null) return null;
        if (publisher.contentLength() == 0) return new byte[0];
        var bytes = new java.io.ByteArrayOutputStream();
        var result = new CompletableFuture<byte[]>();
        publisher.subscribe(
                new Flow.Subscriber<>() {
                    public void onSubscribe(Flow.Subscription s) {
                        s.request(Long.MAX_VALUE);
                    }

                    public void onNext(ByteBuffer item) {
                        var b = new byte[item.remaining()];
                        item.get(b);
                        bytes.writeBytes(b);
                    }

                    public void onError(Throwable ex) {
                        result.completeExceptionally(ex);
                    }

                    public void onComplete() {
                        result.complete(bytes.toByteArray());
                    }
                });
        return result.get(2, TimeUnit.SECONDS);
    }

    private void write() {
        try (var out = new DataOutputStream(new BufferedOutputStream(process.getOutputStream()))) {
            while (!Thread.currentThread().isInterrupted()) {
                var call = outgoing.take();
                if (!pending.containsKey(call.id)) continue;
                out.writeInt(call.id);
                out.writeByte(call.pool);
                var uri = call.request.uri();
                out.writeUTF(
                        uri.getRawPath()
                                + (uri.getRawQuery() == null ? "" : "?" + uri.getRawQuery()));
                var headers = call.request.headers().map();
                out.writeInt(headers.values().stream().mapToInt(List::size).sum());
                for (var entry : headers.entrySet()) {
                    for (String value : entry.getValue()) {
                        out.writeUTF(entry.getKey());
                        out.writeUTF(value);
                    }
                }
                out.writeInt(call.body == null ? -1 : call.body.length);
                if (call.body != null) out.write(call.body);
                out.flush();
            }
        } catch (InterruptedException done) {
            Thread.currentThread().interrupt();
        } catch (IOException ex) {
            fail(ex);
        }
    }

    private void read() {
        try (var in = new DataInputStream(new BufferedInputStream(process.getInputStream()))) {
            if (in.readInt() != 0x56465031)
                throw new IOException("Gateway HTTP peer handshake failed");
            ready.complete(null);
            while (true) {
                int id = in.readInt();
                long sent = in.readLong(), received = in.readLong();
                int status = in.readInt();
                var headers = new TreeMap<String, List<String>>(String.CASE_INSENSITIVE_ORDER);
                for (int i = in.readInt(); i > 0; i--)
                    headers.computeIfAbsent(in.readUTF(), name -> new ArrayList<>())
                            .add(in.readUTF());
                int length = in.readInt();
                if (length < 0 || length > 1024 * 1024)
                    throw new IOException("Invalid peer response size");
                byte[] body = new byte[length];
                in.readFully(body);
                var call = pending.get(id);
                if (call == null) continue;
                call.complete(
                        new Reply(
                                sent,
                                received,
                                status,
                                HttpHeaders.of(headers, (k, v) -> true),
                                body));
            }
        } catch (IOException ex) {
            fail(ex);
        }
    }

    private void fail(IOException failure) {
        ready.completeExceptionally(failure);
        pending.values().forEach(f -> f.completeExceptionally(failure));
        writer.interrupt();
    }

    @Override
    public void close() throws InterruptedException {
        writer.interrupt();
        if (!process.waitFor(15, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            throw new IllegalStateException("Gateway HTTP peer did not exit on EOF");
        }
    }
}

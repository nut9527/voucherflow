package vfload;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;

/**
 * Binary stdio peer for comparing the same Java HTTP/1.1 load inside and outside the test network.
 */
public final class GatewayHttpPeer {
    public static final int READY = 0x56465031;
    private static final Reply END = new Reply(0, 0, 0, 0, Map.of(), new byte[0]);
    private static final Duration TIMEOUT = Duration.ofSeconds(12);

    private GatewayHttpPeer() {}

    public static void main(String[] args) {
        try {
            if (args.length != 1) throw new IllegalArgumentException();
            URI origin = URI.create(args[0]);
            if (!args[0].equals("http://gateway:8080")
                    && !(origin.getPort() > 0
                            && origin.getPort() <= 65535
                            && args[0].equals("http://127.0.0.1:" + origin.getPort()))) {
                throw new IllegalArgumentException();
            }
            run(origin);
        } catch (Exception failure) {
            // The stream contains isolated session credentials. Never print a frame or an exception
            // message.
            System.exit(2);
        }
    }

    private static HttpClient client() {
        return HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .proxy(HttpClient.Builder.NO_PROXY)
                .followRedirects(HttpClient.Redirect.NEVER)
                .connectTimeout(TIMEOUT)
                .build();
    }

    private static void run(URI origin) throws IOException, InterruptedException {
        var input = new DataInputStream(new BufferedInputStream(System.in, 65536));
        var output = new DataOutputStream(new BufferedOutputStream(System.out, 65536));
        var replies = new LinkedBlockingQueue<Reply>();
        // A single platform thread owns stdout. Pipe backpressure cannot pin a virtual HTTP worker.
        var writer =
                Thread.ofPlatform()
                        .name("vf-gateway-output")
                        .start(() -> writeReplies(replies, output));
        try (var claims = client();
                var results = client();
                var tasks = Executors.newVirtualThreadPerTaskExecutor()) {
            output.writeInt(READY);
            output.flush();
            while (true) {
                int id;
                try {
                    id = input.readInt();
                } catch (EOFException end) {
                    break;
                }
                var client = input.readBoolean() ? results : claims;
                String path = input.readUTF();
                int count = input.readInt();
                if (count < 0 || count > 256) throw new IOException();
                String[] headers = new String[count * 2];
                for (int i = 0; i < headers.length; i++) headers[i] = input.readUTF();
                int length = input.readInt();
                if (length < -1 || length > 1_048_576) throw new IOException();
                byte[] body = length < 0 ? null : input.readNBytes(length);
                if (body != null && body.length != length) throw new EOFException();
                tasks.execute(() -> replies.add(send(id, origin, client, path, headers, body)));
            }
        } finally {
            // Executor.close waits for the last task before the writer sees the sentinel.
            replies.add(END);
            writer.join();
        }
    }

    private static Reply send(
            int id, URI origin, HttpClient client, String path, String[] headers, byte[] body) {
        long start = System.currentTimeMillis();
        try {
            if (!path.startsWith("/")
                    || path.startsWith("//")
                    || path.indexOf('#') >= 0
                    || path.indexOf('\\') >= 0) throw new IllegalArgumentException();
            var builder =
                    HttpRequest.newBuilder(URI.create(origin.toString() + path)).timeout(TIMEOUT);
            if (headers.length != 0) builder.headers(headers);
            if (body != null) builder.POST(HttpRequest.BodyPublishers.ofByteArray(body));
            var request = builder.build();
            start = System.currentTimeMillis();
            var response = client.send(request, HttpResponse.BodyHandlers.ofByteArray());
            long end = System.currentTimeMillis();
            return new Reply(
                    id,
                    start,
                    end,
                    response.statusCode(),
                    response.headers().map(),
                    response.body());
        } catch (Exception failure) {
            if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            return new Reply(
                    id,
                    start,
                    System.currentTimeMillis(),
                    0,
                    Map.of(),
                    failure.getClass().getSimpleName().getBytes(StandardCharsets.US_ASCII));
        }
    }

    private static void writeReplies(BlockingQueue<Reply> replies, DataOutputStream output) {
        try {
            for (Reply reply; (reply = replies.take()) != END; ) {
                reply.write(output);
                output.flush();
            }
        } catch (IOException | InterruptedException failure) {
            System.exit(2);
        }
    }

    private record Reply(
            int id,
            long start,
            long end,
            int status,
            Map<String, List<String>> headers,
            byte[] body) {
        private static boolean include(String name) {
            return name.regionMatches(true, 0, "x-vf-", 0, 5)
                    || name.regionMatches(true, 0, "x-p0-", 0, 5)
                    || name.equalsIgnoreCase("retry-after");
        }

        void write(DataOutputStream output) throws IOException {
            output.writeInt(id);
            output.writeLong(start);
            output.writeLong(end);
            output.writeInt(status);
            int count = 0;
            for (var entry : headers.entrySet()) {
                if (include(entry.getKey())) count += entry.getValue().size();
            }
            output.writeInt(count);
            for (var entry : headers.entrySet()) {
                if (!include(entry.getKey())) continue;
                for (String value : entry.getValue()) {
                    output.writeUTF(entry.getKey().toLowerCase(Locale.ROOT));
                    output.writeUTF(value);
                }
            }
            output.writeInt(body.length);
            output.write(body);
        }
    }
}

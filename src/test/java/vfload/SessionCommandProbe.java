package vfload;

import com.example.voucherflow.queue.ClaimIngressTiming;
import io.lettuce.core.RedisFuture;
import io.lettuce.core.event.command.CommandListener;
import io.lettuce.core.event.command.CommandStartedEvent;
import io.lettuce.core.protocol.CommandType;
import io.lettuce.core.protocol.CommandWrapper;
import java.util.StringJoiner;
import java.util.regex.Pattern;

/**
 * Benchmark only. Pair the synchronous Spring Data call with its own Lettuce command, never by key.
 */
public final class SessionCommandProbe {
    private static final Pattern SEQUENCE = Pattern.compile("[1-9][0-9]{0,8}");
    private static final ThreadLocal<SessionCommandProbe> ACTIVE = new ThreadLocal<>();
    static final CommandListener LISTENER = new Listener();

    private final String sequence;
    private final StringJoiner timings;
    private boolean readSeen;
    private String resumeLine;
    private int finds;
    private long findNanos;
    private String outcome = "NONE";
    private Call call;
    boolean reading;

    private SessionCommandProbe(String sequence, boolean steady) {
        this.sequence = sequence;
        timings = steady ? null : new StringJoiner(" ").setEmptyValue("-");
    }

    static SessionCommandProbe enter(String sequence) {
        boolean steady = "steady".equals(sequence);
        if (sequence == null
                || (!steady && !SEQUENCE.matcher(sequence).matches())
                || ACTIVE.get() != null) return null;
        var probe = new SessionCommandProbe(sequence, steady);
        ACTIVE.set(probe);
        return probe;
    }

    static SessionCommandProbe current() {
        return ACTIVE.get();
    }

    // The steady-state read probe is already detached when Spring Session saves the receipt.
    // Observe just this command even when the request has no load sequence.
    static SessionCommandProbe forHashWrite() {
        var probe = current();
        if (probe != null) return probe;
        var write = new SessionCommandProbe(null, true);
        ACTIVE.set(write);
        return write;
    }

    String finish() {
        ACTIVE.remove();
        if (timings == null) return null;
        return "VF_SESSION_READ "
                + sequence
                + " "
                + finds
                + " "
                + findNanos
                + " "
                + outcome
                + " "
                + timings;
    }

    String resumeLine() {
        return resumeLine;
    }

    void find(long nanos, String result) {
        if (timings == null) return;
        finds++;
        findNanos += nanos;
        if ("NONE".equals(outcome)
                || "HIT".equals(outcome)
                || ("MISS".equals(outcome) && !"HIT".equals(result))) outcome = result;
    }

    void begin(String operation, long start) {
        if (timings == null
                && !"HASH_WRITE".equals(operation)
                && (readSeen || !"READ".equals(operation))) return;
        call = new Call(operation, start);
    }

    void end(long returned, boolean success) {
        end(returned, success, false);
    }

    void end(long returned, boolean success, boolean timeout) {
        if (sequence == null) ACTIVE.remove();
        var completed = call;
        if (completed == null) return;
        call = null;
        // Use one completion snapshot for all reports, even if a late callback races with return.
        var done = completed.completion;
        if ("HASH_WRITE".equals(completed.operation)) {
            long sent = completed.starts == 1 ? completed.dispatched : 0;
            long callback = sent != 0 && done != null && returned - done.at >= 0 ? done.at : 0;
            ClaimIngressTiming.hashWrite(completed.start, sent, callback, returned, timeout);
            if (timings == null) return;
        }
        String pairing = completed.pairing(returned, success, done);
        if (!readSeen && "READ".equals(completed.operation)) {
            readSeen = true;
            if ("MATCHED".equals(pairing)) {
                resumeLine =
                        "VF_REDIS_RESUME "
                                + done.at
                                + " "
                                + (returned - done.at)
                                + " "
                                + (done.at - completed.dispatched);
            }
            // No per-request read report in steady state.
            if (timings == null) ACTIVE.remove();
        }
        if (timings != null) timings.add(completed.timing(returned, pairing, done));
    }

    private static final class Listener implements CommandListener {
        @Override
        public void commandStarted(CommandStartedEvent event) {
            var probe = ACTIVE.get();
            if (probe == null || probe.call == null) return;
            var current = probe.call;
            if (++current.starts != 1) return;
            var command = event.getCommand();
            if (!(command.getType() instanceof CommandType type) || !current.matches(type)) return;
            RedisFuture<?> future = CommandWrapper.unwrap(command, RedisFuture.class);
            if (future == null) return;
            current.dispatched = System.nanoTime();
            // Callback can run on the event loop after return. Capture this call only, never a
            // request or result.
            future.whenComplete(
                    (ignored, error) ->
                            current.completion = new Completion(System.nanoTime(), error == null));
        }
    }

    record Completion(long at, boolean success) {}

    static final class Call {
        final String operation;
        final long start;
        int starts;
        long dispatched;
        volatile Completion completion;

        Call(String operation, long start) {
            this.operation = operation;
            this.start = start;
        }

        boolean matches(CommandType type) {
            return switch (operation) {
                case "READ", "RECEIPT_READ" -> type == CommandType.HGETALL;
                case "EXISTS" -> type == CommandType.EXISTS;
                case "HASH_WRITE" -> type == CommandType.HMSET || type == CommandType.HSET;
                case "EXPIRE" -> type == CommandType.PEXPIREAT || type == CommandType.EXPIREAT;
                case "SCRIPT" -> type == CommandType.EVALSHA || type == CommandType.EVAL;
                default -> false;
            };
        }

        String pairing(long returned, boolean success, Completion done) {
            if (starts > 1) return "MULTIPLE";
            if (!success || (done != null && !done.success)) return "FAILED";
            if (starts == 0 || dispatched == 0) return "NO_START";
            if (done == null) return "NO_COMPLETION";
            if (dispatched - start < 0 || done.at - dispatched < 0 || returned - done.at < 0)
                return "UNORDERED";
            return "MATCHED";
        }

        String timing(long returned, String pairing, Completion done) {
            long total = returned - start;
            if (!"MATCHED".equals(pairing))
                return operation + ":" + pairing + ":" + total + ":0:0:0";
            return operation
                    + ":MATCHED:"
                    + total
                    + ":"
                    + (dispatched - start)
                    + ":"
                    + (done.at - dispatched)
                    + ":"
                    + (returned - done.at);
        }
    }
}

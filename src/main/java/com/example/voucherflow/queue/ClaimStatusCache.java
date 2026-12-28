package com.example.voucherflow.queue;

import com.example.voucherflow.protection.BoundedSingleFlight;
import com.example.voucherflow.queue.ClaimDecisions.Result;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Component
public class ClaimStatusCache {
    record OwnedResult(long userId, Result result) {}

    private record Key(UUID id, long userId) {
        String redisKey() {
            return "vf:claim:status:v1:" + userId + ":" + id;
        }
    }

    private record Snapshot(Optional<Result> result, String generation) {}

    private static final Snapshot MISS = new Snapshot(Optional.empty(), "");
    // A miss gets a short-lived generation before the origin read. Eviction cancels late transient
    // writes.
    private static final DefaultRedisScript<String> READ =
            new DefaultRedisScript<>(
                    """
            local value = redis.call('GET', KEYS[1])
            if value then return value end
            redis.call('SET', KEYS[1], ARGV[1], 'EX', 2)
            return ARGV[1]
            """,
                    String.class);
    private static final DefaultRedisScript<Long> ADVANCE =
            new DefaultRedisScript<>(
                    """
            local written = 0
            for i, key in ipairs(KEYS) do
                local current = redis.call('GET', key)
                local value = ARGV[i + 2]
                local terminal = string.sub(value, 1, 1) == '2'
                if (terminal and (not current or string.sub(current, 1, 1) ~= '2'))
                    or (not terminal and current == ARGV[2]) then
                    redis.call('SET', key, value, 'EX', ARGV[1])
                    written = written + 1
                end
            end
            return written
            """,
                    Long.class);
    private final StringRedisTemplate redis;
    private final ObjectMapper json;
    private final MeterRegistry metrics;
    private final boolean enabled;
    private final Semaphore originCapacity;
    private final BoundedSingleFlight<Key, Optional<Result>> loads;
    private final AtomicInteger active;

    public ClaimStatusCache(
            StringRedisTemplate redis,
            ObjectMapper json,
            MeterRegistry metrics,
            @Value("${voucherflow.messaging.status-cache-enabled:false}") boolean enabled,
            @Value("${voucherflow.messaging.status-db-concurrency:4}") int concurrency) {
        if (concurrency < 1)
            throw new IllegalArgumentException("status-db-concurrency must be positive");
        this.redis = redis;
        this.json = json;
        this.metrics = metrics;
        this.enabled = enabled;
        this.originCapacity = new Semaphore(concurrency);
        this.loads = originFlights();
        this.active = metrics.gauge("vf.claim.status.origin.active", new AtomicInteger());
    }

    boolean enabled() {
        return enabled;
    }

    Optional<Result> lookup(
            UUID id, long userId, boolean hasTicket, Supplier<Optional<Result>> database) {
        return lookup(id, userId, hasTicket, false, database);
    }

    Optional<Result> lookup(
            UUID id,
            long userId,
            boolean hasTicket,
            boolean bounded,
            Supplier<Optional<Result>> database) {
        var key = new Key(id, userId);
        var slot = enabled ? read(key) : MISS;
        var cached = slot.result();
        if (cached.isPresent() && (hasTicket || !"QUEUED".equals(cached.get().status()))) {
            metrics.counter("vf.claim.status.cache", "outcome", "hit").increment();
            return cached;
        }
        Supplier<Optional<Result>> query = () -> query(key, database, slot.generation());
        Optional<Result> decision = enabled || bounded ? loads.load(key, query) : query.get();
        if (decision.isPresent() || !hasTicket) return decision;
        var pending = new Result(id.toString(), "QUEUED", null, null, null);
        write(key, pending, slot.generation());
        return Optional.of(pending);
    }

    Optional<Result> cachedTerminal(UUID id, long userId) {
        if (!enabled) return Optional.empty();
        var key = new Key(id, userId);
        try {
            String raw = redis.opsForValue().get(key.redisKey());
            if (raw == null || !raw.startsWith("2")) return Optional.empty();
            return Optional.of(decode(key, raw));
        } catch (RuntimeException ex) {
            metrics.counter("vf.claim.status.cache", "outcome", "read_error").increment();
            return Optional.empty();
        }
    }

    Optional<Result> loadForWait(UUID id, long userId, Supplier<Optional<Result>> database) {
        var key = new Key(id, userId);
        return loads.load(key, () -> query(key, database, ""));
    }

    <K, V> BoundedSingleFlight<K, V> originFlights() {
        return new BoundedSingleFlight<>(
                256, originCapacity, Duration.ofMillis(500), true, Duration.ofMillis(150));
    }

    private Optional<Result> query(
            Key key, Supplier<Optional<Result>> database, String generation) {
        metrics.counter("vf.claim.status.origin").increment();
        active.incrementAndGet();
        Optional<Result> result;
        try {
            result = database.get();
        } finally {
            active.decrementAndGet();
        }
        result.ifPresent(value -> write(key, value, generation));
        return result;
    }

    private Snapshot read(Key key) {
        try {
            String raw = redis.execute(READ, List.of(key.redisKey()), "!" + UUID.randomUUID());
            if (raw == null) return MISS;
            if (raw.startsWith("!")) return new Snapshot(Optional.empty(), raw);
            return new Snapshot(Optional.of(decode(key, raw)), "");
        } catch (RuntimeException ex) {
            metrics.counter("vf.claim.status.cache", "outcome", "read_error").increment();
            return MISS;
        }
    }

    private Result decode(Key key, String raw) {
        var result = json.readValue(raw.substring(1), Result.class);
        if (!key.id.toString().equals(result.claimId()) || rank(result) != raw.charAt(0)) {
            throw new IllegalArgumentException("Invalid cached claim");
        }
        return result;
    }

    void publish(long userId, Result result) {
        if (enabled && rank(result) == '2') {
            write(new Key(UUID.fromString(result.claimId()), userId), result, "");
        }
    }

    void publishBatch(List<OwnedResult> results) {
        if (!enabled || results.isEmpty()) return;
        try {
            var keys = new ArrayList<String>(results.size());
            var args = new ArrayList<String>(results.size() + 2);
            args.add("600");
            args.add("");
            for (var row : results) {
                var result = row.result();
                char rank = rank(result);
                if (rank == '2') {
                    keys.add(new Key(UUID.fromString(result.claimId()), row.userId()).redisKey());
                    args.add(rank + json.writeValueAsString(result));
                }
            }
            if (!keys.isEmpty()) redis.execute(ADVANCE, keys, args.toArray());
        } catch (RuntimeException ex) {
            String cause =
                    ex instanceof DataAccessException failure
                            ? failure.getMostSpecificCause().getMessage()
                            : null;
            if (cause != null && cause.startsWith("CROSSSLOT")) {
                for (var row : results) publish(row.userId(), row.result());
                return;
            }
            metrics.counter("vf.claim.status.cache", "outcome", "write_error")
                    .increment(results.size());
        }
    }

    private void write(Key key, Result result, String generation) {
        if (!enabled) return;
        try {
            char rank = rank(result);
            if (rank == '2' || !generation.isEmpty()) {
                redis.execute(
                        ADVANCE,
                        List.of(key.redisKey()),
                        rank == '2' ? "600" : "2",
                        generation,
                        rank + json.writeValueAsString(result));
            }
        } catch (RuntimeException ex) {
            metrics.counter("vf.claim.status.cache", "outcome", "write_error").increment();
        }
    }

    private static char rank(Result result) {
        return switch (result.status()) {
            case "QUEUED" -> '0';
            case "PROCESSING" -> '1';
            case "FULFILLED", "FAILED", "REJECTED" -> '2';
            default -> throw new IllegalArgumentException("Invalid claim status");
        };
    }
}

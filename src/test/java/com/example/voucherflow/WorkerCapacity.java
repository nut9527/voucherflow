package com.example.voucherflow;

import com.example.voucherflow.queue.ClaimCommand;
import com.example.voucherflow.queue.mapper.ClaimInboxAdmissionMapper;
import com.example.voucherflow.queue.mapper.ClaimInboxAdmissionMapper.Admission;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * A single SQL producer keeps the real campaign's slots full. Never issue or release from the
 * fixture.
 */
final class WorkerCapacity {
    static final int SLOTS =
            Integer.getInteger("voucherflow.messaging.inbox-capacity-per-campaign", 512);
    static final int STOCK = SLOTS == 512 ? 200_000 : 480_000;
    static final int TARGET = 720 * 40;
    private static final long LEAD_MS = 6_000;
    private static final long WINDOW_NS = TimeUnit.SECONDS.toNanos(40);

    private final JdbcTemplate jdbc;
    private final TransactionTemplate writer;
    private final ClaimInboxAdmissionMapper admissions;
    private final StringRedisTemplate redis;
    private final long campaign;
    private int supplied;
    private int retries;
    private long nextHint;

    WorkerCapacity(
            JdbcTemplate jdbc,
            TransactionTemplate tx,
            ClaimInboxAdmissionMapper admissions,
            StringRedisTemplate redis,
            long campaign) {
        this.jdbc = jdbc;
        this.writer = new TransactionTemplate(tx.getTransactionManager());
        writer.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        this.admissions = admissions;
        this.redis = redis;
        this.campaign = campaign;
    }

    int supplied() {
        return supplied;
    }

    // No sessions or HTTP traffic in the capacity window. Users belong to this disposable database.
    private List<Long> seed() {
        for (int base = 0; base < STOCK; base += 1000) {
            jdbc.update(
                    """
                    INSERT INTO users(username,password_hash,role)
                    WITH RECURSIVE seq(n) AS (SELECT 0 UNION ALL SELECT n+1 FROM seq WHERE n<999)
                    SELECT CONCAT('worker-fixture-',?+n),'fixture','USER' FROM seq
                    """,
                    base);
        }
        var users =
                jdbc.queryForList(
                        "SELECT id FROM users WHERE username LIKE 'worker-fixture-%' ORDER BY id",
                        Long.class);
        if (users.size() != STOCK) throw new IllegalStateException("Unexpected fixture users");
        return users;
    }

    private void add(List<Long> users, int limit) {
        int added;
        try {
            added =
                    writer.execute(
                            status -> {
                                var free = admissions.lockFreeSlots(campaign, limit);
                                if (free.isEmpty()) return 0;
                                var rows = new ArrayList<Admission>(free.size());
                                for (int slot : free) {
                                    long user = users.get(supplied + rows.size());
                                    rows.add(
                                            new Admission(
                                                    user,
                                                    ClaimCommand.idFor(campaign, user).toString(),
                                                    slot));
                                }
                                if (admissions.occupySlots(campaign, free) != rows.size()
                                        || admissions.insert(campaign, rows) != rows.size())
                                    throw new IllegalStateException(
                                            "Admission count differs from occupied slots");
                                return rows.size();
                            });
        } catch (TransientDataAccessException contention) {
            if (++retries > 100) throw contention;
            return;
        }
        supplied += added;
        // Match the production hint coalescing period. Full batches also requeue themselves.
        if (added > 0 && System.nanoTime() >= nextHint) {
            redis.convertAndSend("vf:claim:inbox:ready:v1", Long.toString(campaign));
            nextHint = System.nanoTime() + 24_000_000L;
        }
    }

    record Snapshot(
            long fromNs,
            long toNs,
            long dbMs,
            int supplied,
            int pending,
            int ready,
            int carried,
            long oldestMs) {
        int done() {
            return supplied - pending;
        }
    }

    // A previously submitted row still due with its original timestamp has survived this entire
    // refill interval. Retried rows can become due again, so exclude them from the carry proof.
    private Snapshot snapshot(long previousUser, long originNs) {
        long from = System.nanoTime() - originNs;
        return jdbc.queryForObject(
                """
                SELECT CAST(UNIX_TIMESTAMP(UTC_TIMESTAMP(3))*1000 AS SIGNED), COUNT(*),
                       COUNT(IF(available_at<=UTC_TIMESTAMP(3),1,NULL)),
                       COUNT(IF(available_at=accepted_at AND available_at<=UTC_TIMESTAMP(3) AND user_id<=?,1,NULL)),
                       COALESCE(TIMESTAMPDIFF(MICROSECOND,MIN(accepted_at),UTC_TIMESTAMP(3)) DIV 1000,0)
                FROM claim_inbox FORCE INDEX (ix_claim_inbox_campaign_due)
                WHERE campaign_id=? AND status='PENDING'
                """,
                (r, n) ->
                        new Snapshot(
                                from,
                                System.nanoTime() - originNs,
                                r.getLong(1),
                                supplied,
                                r.getInt(2),
                                r.getInt(3),
                                r.getInt(4),
                                r.getLong(5)),
                previousUser,
                campaign);
    }

    record Supply(
            boolean continuous,
            int confirmed,
            int possible,
            int minCarried,
            int minReady,
            int maxPending,
            long peakAgeMs,
            int observations,
            long measuredFromNs,
            long measuredToNs,
            int fromDone,
            int toDone,
            int duringSupply,
            long largestSampleGapNs) {}

    static Supply assess(List<Snapshot> samples) {
        var prior = samples.getFirst();
        Snapshot first = null, last = null, after = null, before = null;
        int carry = Integer.MAX_VALUE, ready = Integer.MAX_VALUE, pending = 0, count = 0;
        long age = 0, gap = 0;
        for (var s : samples) {
            if (s.done() < prior.done()
                    || s.supplied() < prior.supplied()
                    || s.pending() > s.supplied()
                    || s.carried() > s.ready()
                    || s.ready() > s.pending()
                    || s.toNs() < s.fromNs())
                throw new IllegalStateException("Inconsistent inbox counts");
            if (s.toNs() <= 0) before = s;
            if (s.fromNs() >= 0 && s.toNs() <= WINDOW_NS) {
                if (first == null) first = s;
                last = s;
            }
            if (s.toNs() >= 0) {
                count++;
                gap = Math.max(gap, s.toNs() - prior.fromNs());
                carry = Math.min(carry, s.carried());
                ready = Math.min(ready, s.ready());
                pending = Math.max(pending, s.pending());
                age = Math.max(age, s.oldestMs());
            }
            if (s.fromNs() >= WINDOW_NS) {
                after = s;
                break;
            }
            prior = s;
        }
        if (before == null || first == null || after == null)
            throw new IllegalStateException("Incomplete 40 second observation");
        // No producer transaction runs during a snapshot. Subtract the pending rows from the
        // number of supplies committed before that snapshot. Use only fully enclosed reads.
        return new Supply(
                carry > 0,
                last.done() - first.done(),
                after.done() - before.done(),
                carry,
                ready,
                pending,
                age,
                count,
                first.fromNs(),
                last.toNs(),
                first.done(),
                last.done(),
                last.supplied() - first.supplied(),
                gap);
    }

    private record Locks(long waits, long millis) {}

    private Locks locks() {
        return jdbc.query(
                "SHOW GLOBAL STATUS WHERE Variable_name IN ('Innodb_row_lock_waits','Innodb_row_lock_time')",
                rs -> {
                    var values = new TreeMap<String, Long>(String.CASE_INSENSITIVE_ORDER);
                    while (rs.next()) values.put(rs.getString(1), rs.getLong(2));
                    return new Locks(
                            values.get("Innodb_row_lock_waits"),
                            values.get("Innodb_row_lock_time"));
                });
    }

    private record Links(int linked, int people, int orders, int vouchers) {}

    private Links links() {
        return jdbc.queryForObject(
                """
                SELECT COUNT(*), COUNT(DISTINCT i.user_id), COUNT(DISTINCT o.id), COUNT(DISTINCT v.id)
                FROM claim_inbox i
                JOIN claim_results r ON r.claim_id=i.claim_id AND r.user_id=i.user_id AND r.campaign_id=i.campaign_id
                JOIN fulfillment_orders o ON o.id=r.order_id AND o.campaign_id=i.campaign_id AND o.user_id=i.user_id
                JOIN user_vouchers v ON v.order_id=o.id AND v.campaign_id=i.campaign_id AND v.user_id=i.user_id
                WHERE i.campaign_id=? AND i.status='DONE' AND r.rejection IS NULL AND o.status='FULFILLED'
                  AND v.status='UNUSED' AND v.redemption_code IS NOT NULL AND v.expires_at>UTC_TIMESTAMP(3)
                """,
                (r, n) -> new Links(r.getInt(1), r.getInt(2), r.getInt(3), r.getInt(4)),
                campaign);
    }

    Map<String, Object> run(List<Path> workerLogs) throws Exception {
        System.out.println("Worker capacity: creating distinct SQL fixture users");
        int slots =
                jdbc.queryForObject(
                        "SELECT COUNT(*) FROM claim_inbox_slots WHERE campaign_id=? AND occupied=0",
                        Integer.class,
                        campaign);
        if (slots != SLOTS)
            throw new IllegalStateException("Unexpected campaign capacity " + slots);
        var users = seed();
        add(users, slots);
        var samples = new ArrayList<Snapshot>();
        var anchor = snapshot(users.get(supplied - 1), 0);
        long originNs =
                anchor.fromNs() + (anchor.toNs() - anchor.fromNs()) / 2 + LEAD_MS * 1_000_000;
        long startMs = anchor.dbMs() + LEAD_MS;
        long logAt = 0;
        Locks previous = null, current = null;
        var s = anchor;
        while (System.nanoTime() - originNs < WINDOW_NS + 500_000_000L) {
            long at = System.nanoTime() - originNs;
            if (previous == null && at >= -200_000_000L) previous = locks();
            if (current == null && at >= WINDOW_NS) current = locks();
            if (at >= logAt) {
                System.out.printf(
                        "Worker capacity: %d s, supplied=%d done=%d ready=%d%n",
                        at / 1_000_000_000, supplied, s.done(), s.ready());
                logAt += 5_000_000_000L;
            }
            long priorUser = users.get(supplied - 1);
            if (s.pending() > slots - 32) {
                Thread.sleep(5);
            } else if (supplied < users.size()) {
                add(users, Math.min(slots == 512 ? 192 : 512, users.size() - supplied));
            } else {
                Thread.sleep(20);
            }
            s = snapshot(priorUser, originNs);
            samples.add(s);
        }
        if (current == null) current = locks();
        var supply = assess(samples);
        long stop = System.nanoTime();
        System.out.printf(
                "Worker capacity: draining %d pending, min carried=%d%n",
                s.pending(), supply.minCarried());
        while (s.pending() != 0 && System.nanoTime() - stop < TimeUnit.SECONDS.toNanos(30)) {
            Thread.sleep(25);
            s = snapshot(users.get(supplied - 1), originNs);
        }
        long drainMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - stop);
        if (s.pending() != 0) throw new IllegalStateException("Inbox failed to drain");
        var perWorker = new TreeMap<String, Integer>();
        var commits = QueuedClaimLoadCheck.commitTimes(workerLogs, campaign, supplied, perWorker);
        var expected = new HashSet<>(users.subList(0, supplied));
        if (!commits.keySet().equals(expected))
            throw new IllegalStateException("Worker commit users differ from input");
        var windows = new HashMap<Long, CommitBoundaryDiagnostics.CommitWindow>();
        // Include the lead-in in timeline buckets to keep negative millisecond offsets out of
        // second 0.
        var timeline =
                QueuedWorkerDiagnostics.timeline(
                        workerLogs,
                        campaign,
                        startMs - LEAD_MS,
                        List.of(),
                        Map.of(),
                        expected,
                        8,
                        windows);
        if (!windows.keySet().equals(expected))
            throw new IllegalStateException("Incomplete commit intervals");
        var window = WorkerCommitWindow.summarize(startMs, windows.values());
        var links = links();
        boolean matched = links.equals(new Links(supplied, supplied, supplied, supplied));
        var refills =
                jdbc.queryForMap(
                        """
                SELECT COUNT(*) AS batches, COALESCE(SUM(unit_count),0) AS units
                FROM stock_unit_replenishments WHERE campaign_id=? AND created_at>=FROM_UNIXTIME(?)
                  AND created_at<FROM_UNIXTIME(?)
                """,
                        campaign,
                        startMs / 1000.0,
                        (startMs + 40_000) / 1000.0);
        int batches = ((Number) refills.get("batches")).intValue();
        String verdict;
        if (!matched) verdict = "AUDIT_FAILED";
        else if (!supply.continuous()) verdict = "SUPPLY_UNPROVEN";
        else if (batches < 2) verdict = "REFILL_UNPROVEN";
        else if (window.confirmed() >= TARGET && supply.confirmed() >= TARGET) verdict = "PASS";
        else if (window.possible() < TARGET && supply.possible() < TARGET) verdict = "BELOW_TARGET";
        else verdict = "BOUNDARY_UNCERTAIN";

        var report = new LinkedHashMap<String, Object>();
        report.put("scenario", "worker-capacity");
        report.put("seconds", 40);
        report.put("target", TARGET);
        report.put("slots", slots);
        report.put("supplied", supplied);
        report.put("producerRetries", retries);
        report.put("drainMs", drainMs);
        report.put("links", links);
        report.put("supply", supply);
        report.put("window", window);
        report.put("startMs", startMs);
        report.put("refills", refills);
        report.put("rowLockWaits", current.waits() - previous.waits());
        report.put("rowLockTimeMs", current.millis() - previous.millis());
        report.put("perWorker", perWorker);
        report.put("timelineStartMs", startMs - LEAD_MS);
        report.put("timeline", timeline);
        report.put("observations", samples);
        report.put("verdict", verdict);
        return report;
    }
}

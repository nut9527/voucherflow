package com.example.voucherflow;

import com.example.voucherflow.QueuedClaimLoadCheck.ClientClock;
import com.example.voucherflow.QueuedClaimLoadCheck.Sample;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;

/** 独立诊断。只使用完整落在边界一侧的主库普通读，按客户端单调时钟排序。 */
final class MixedCommitSnapshots {
    private static final String UTC_US = "TIMESTAMPDIFF(MICROSECOND,'1970-01-01 00:00:00',UTC_TIMESTAMP(6))";
    private static final String DONE = "SELECT " + UTC_US + ", COUNT(*) FROM claim_inbox "
            + "FORCE INDEX (ix_claim_inbox_campaign_due) WHERE campaign_id=? AND status='DONE'";
    private static final String PENDING = "SELECT " + UTC_US + ", p.user_id FROM (SELECT 1) t "
            + "LEFT JOIN claim_inbox p FORCE INDEX (ix_claim_inbox_campaign_due) "
            + "ON p.campaign_id=? AND p.status='PENDING'";
    private final List<ScheduledFuture<Read>> jobs = new ArrayList<>();
    private final long start, end;
    private final ClientClock clock;

    record Read(long before, long after, long dbUs, Long done, Set<Long> pending) {}
    record Reading(long fromUs, long toUs, long dbUs, Long done, Integer pending) {}
    record Edge(long second, long clientEpochUs, long received, Long doneMin, Long doneMax, Long outstandingMin, Long outstandingMax,
            List<Reading> reads) {
        boolean bounded() {
            return doneMin != null && doneMax != null && doneMin <= doneMax
                    && outstandingMin != null && outstandingMax != null && outstandingMin <= outstandingMax;
        }
    }
    record Report(Edge start, Edge end, Long confirmedMin, Long confirmedMax, String verdict) {}

    record StockSource(int timelineRow, int bucket, int firstUnit, long createdMs) {}

    // 排空后只查边界上可能在途的订单。补货记录时间是写入时间，不是提交时间。
    static List<StockSource> stockSources(JdbcTemplate jdbc, long campaign,
            List<ClaimDeliveryEvidence.Arrival> arrivals, long startMs, long endMs) {
        var rows = new HashMap<Long, Integer>();
        for (int i = 0; i < arrivals.size(); i++) {
            var a = arrivals.get(i);
            if (!a.accepted() || a.receiptAtMs() == null || a.committedAtMs() == null) continue;
            if ((a.receiptAtMs() < startMs && a.committedAtMs() >= startMs)
                    || (a.receiptAtMs() < endMs && a.committedAtMs() >= endMs))
                rows.put(a.userId(), i + 1);
        }
        if (rows.isEmpty()) return List.of();
        return new NamedParameterJdbcTemplate(jdbc).query("""
                SELECT o.user_id, u.bucket_no, b.first_unit_no, UNIX_TIMESTAMP(b.created_at)*1000
                FROM fulfillment_orders o
                JOIN stock_units u ON u.order_id=o.id AND u.campaign_id=o.campaign_id
                JOIN stock_unit_replenishments b ON b.campaign_id=u.campaign_id AND b.bucket_no=u.bucket_no
                    AND u.unit_no>=b.first_unit_no AND u.unit_no<b.first_unit_no+b.unit_count
                WHERE o.campaign_id=:campaign AND o.user_id IN (:users)
                ORDER BY o.user_id
                """, Map.of("campaign", campaign, "users", rows.keySet()),
                (rs, i) -> new StockSource(rows.get(rs.getLong(1)), rs.getInt(2), rs.getInt(3), rs.getLong(4)));
    }

    private MixedCommitSnapshots(long hotStart, int seconds, ClientClock clock) {
        this.clock = clock;
        // 与 throughputSegment 的整数毫秒窗口一致。
        long origin = hotStart - Math.floorMod(clock.epochNanos(hotStart), 1_000_000L);
        start = origin + TimeUnit.SECONDS.toNanos(10);
        end = origin + TimeUnit.SECONDS.toNanos(seconds - 10);
    }

    static MixedCommitSnapshots schedule(ScheduledExecutorService monitor, JdbcTemplate jdbc, long campaign,
            long hotStart, int seconds, ClientClock clock) {
        var probe = new MixedCommitSnapshots(hotStart, seconds, clock);
        for (long edge : new long[] {probe.start, probe.end}) {
            // 先走覆盖索引统计 DONE。边界附近仅查少量待办，避免反复扫描全部已完成行。
            for (int ms : new int[] {-120, -45, -22, -10, -5, -2, 0, 3, 8, 32}) {
                boolean count = ms == -120 || ms == -45 || ms == 3 || ms == 32;
                long delay = edge + TimeUnit.MILLISECONDS.toNanos(ms) - System.nanoTime();
                probe.jobs.add(monitor.schedule(() -> read(jdbc, campaign, count), delay, TimeUnit.NANOSECONDS));
            }
        }
        return probe;
    }

    private static Read read(JdbcTemplate jdbc, long campaign, boolean count) {
        long before = System.nanoTime();
        var pending = new HashSet<Long>();
        return jdbc.query(count ? DONE : PENDING, rs -> {
            if (!rs.next()) throw new IllegalStateException("缺少主库时钟");
            long dbUs = rs.getLong(1);
            Long done = count ? rs.getLong(2) : null;
            if (!count) do {
                long user = rs.getLong(2);
                if (!rs.wasNull()) pending.add(user);
            } while (rs.next());
            // 到达最后一行时已取得整份只读快照。
            return new Read(before, System.nanoTime(), dbUs, done, count ? null : pending);
        }, campaign);
    }

    Report report(List<Sample> sent, boolean audited, long target) throws Exception {
        var reads = new ArrayList<Read>();
        for (var job : jobs) reads.add(job.get());
        var first = edge(10, start, clock, sent, reads.subList(0, reads.size() / 2));
        var last = edge(10 + TimeUnit.NANOSECONDS.toSeconds(end - start), end, clock, sent,
                reads.subList(reads.size() / 2, reads.size()));
        return compare(first, last, audited, target);
    }

    static Report compare(Edge first, Edge last, boolean audited, long target) {
        if (!audited || !first.bounded() || !last.bounded())
            return new Report(first, last, null, null, audited ? "UNBOUNDED" : "HOT_AUDIT_INCOMPLETE");
        long min = last.doneMin - first.doneMax, max = last.doneMax - first.doneMin;
        String verdict = min >= target && last.outstandingMax <= first.outstandingMin ? "CONFIRMED"
                : max < target || last.outstandingMin > first.outstandingMax ? "SHORTFALL" : "INCONCLUSIVE";
        return new Report(first, last, min, max, verdict);
    }

    static Edge edge(long second, long at, ClientClock clock, List<Sample> sent, List<Read> reads) {
        var received = sent.stream().filter(s -> s.valid() && s.receivedNanos() < at).toList();
        var observed = new ArrayList<Reading>();
        Long floor = null, ceiling = null, low = null, high = null;
        for (var r : reads) {
            observed.add(new Reading(Math.floorDiv(r.before - at, 1000), Math.ceilDiv(r.after - at, 1000),
                    r.dbUs, r.done, r.pending == null ? null : r.pending.size()));
            if (r.after < at) {
                if (r.done != null) floor = r.done;
                else {
                    // 早于读开始就已收到回执且不在待办集中，必然已完成。其余均计入积压上界。
                    long visible = received.stream().filter(s -> s.receivedNanos() < r.before
                            && !r.pending.contains(s.user())).count();
                    high = received.size() - visible;
                    if (floor != null) floor = Math.max(floor, visible);
                }
            } else if (r.before >= at) {
                if (r.done != null) {
                    if (ceiling == null) ceiling = r.done;
                } else if (low == null) {
                    low = received.stream().filter(s -> r.pending.contains(s.user())).count();
                }
            }
        }
        return new Edge(second, clock.epochNanos(at) / 1000, received.size(), floor, ceiling, low, high, observed);
    }
}

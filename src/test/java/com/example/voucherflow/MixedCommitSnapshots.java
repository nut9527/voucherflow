package com.example.voucherflow;

import com.example.voucherflow.QueuedClaimLoadCheck.Account;
import com.example.voucherflow.QueuedClaimLoadCheck.ClientClock;
import com.example.voucherflow.QueuedClaimLoadCheck.Sample;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;

/** 独立诊断。只使用完整落在边界一侧的主库普通读，按客户端单调时钟排序。 */
final class MixedCommitSnapshots {
    private static final String UTC_US =
            "TIMESTAMPDIFF(MICROSECOND,'1970-01-01 00:00:00',UTC_TIMESTAMP(6))";
    private static final String DONE =
            "SELECT "
                    + UTC_US
                    + ", COUNT(*) FROM claim_inbox "
                    + "FORCE INDEX (ix_claim_inbox_campaign_due) WHERE campaign_id=? AND status='DONE'";
    private static final String PENDING =
            "SELECT "
                    + UTC_US
                    + ", p.user_id, 0 FROM (SELECT 1) t "
                    + "LEFT JOIN claim_inbox p FORCE INDEX (ix_claim_inbox_campaign_due) "
                    + "ON p.campaign_id=? AND p.status='PENDING'";
    // 同一条普通读内取两类事实，订单按活动和用户的唯一索引做覆盖范围扫描。
    private static final String WITH_ORDERS =
            PENDING
                    + " UNION ALL SELECT "
                    + UTC_US
                    + ", user_id, 1 "
                    + "FROM fulfillment_orders FORCE INDEX (uk_order_campaign_user) "
                    + "WHERE campaign_id=? AND user_id BETWEEN ? AND ?";
    private final List<ScheduledFuture<Read>> startJobs = new ArrayList<>(),
            endJobs = new ArrayList<>();
    private final long start, end;
    private final ClientClock clock;

    record Range(long first, long last) {
        boolean covers(long user) {
            return user >= first && user <= last;
        }
    }

    record Read(
            long before,
            long after,
            long dbUs,
            Long done,
            Set<Long> pending,
            Range range,
            Set<Long> orders) {
        Read(long before, long after, long dbUs, Long done, Set<Long> pending) {
            this(before, after, dbUs, done, pending, null, Set.of());
        }
    }

    record Reading(
            long fromUs,
            long toUs,
            long dbUs,
            Long done,
            Integer pending,
            Integer orders,
            Long orderRangeWidth) {
        Reading(long fromUs, long toUs, long dbUs, Long done, Integer pending, Integer orders) {
            this(fromUs, toUs, dbUs, done, pending, orders, null);
        }
    }

    record OrderEvidence(
            long knownDone,
            long knownNotDone,
            long originalDoneMin,
            long originalDoneMax,
            long originalOutstandingMin,
            long originalOutstandingMax,
            boolean consistent) {}

    record Edge(
            long second,
            long clientEpochUs,
            long received,
            Long doneMin,
            Long doneMax,
            Long outstandingMin,
            Long outstandingMax,
            List<Reading> reads,
            OrderEvidence orderEvidence,
            Long gapUs,
            Long spanUs) {
        Edge(
                long second,
                long clientEpochUs,
                long received,
                Long doneMin,
                Long doneMax,
                Long outstandingMin,
                Long outstandingMax,
                List<Reading> reads,
                OrderEvidence orderEvidence) {
            this(
                    second,
                    clientEpochUs,
                    received,
                    doneMin,
                    doneMax,
                    outstandingMin,
                    outstandingMax,
                    reads,
                    orderEvidence,
                    null,
                    null);
        }

        Edge(
                long second,
                long clientEpochUs,
                long received,
                Long doneMin,
                Long doneMax,
                Long outstandingMin,
                Long outstandingMax,
                List<Reading> reads) {
            this(
                    second,
                    clientEpochUs,
                    received,
                    doneMin,
                    doneMax,
                    outstandingMin,
                    outstandingMax,
                    reads,
                    null);
        }

        boolean bounded() {
            return doneMin != null
                    && doneMax != null
                    && doneMin <= doneMax
                    && outstandingMin != null
                    && outstandingMax != null
                    && outstandingMin <= outstandingMax;
        }
    }

    record Report(Edge start, Edge end, Long confirmedMin, Long confirmedMax, String verdict) {}

    record StockSource(int timelineRow, int bucket, int firstUnit, long createdMs) {}

    // 排空后只查边界上可能在途的订单。补货记录时间是写入时间，不是提交时间。
    static List<StockSource> stockSources(
            JdbcTemplate jdbc,
            long campaign,
            List<ClaimDeliveryEvidence.Arrival> arrivals,
            long startMs,
            long endMs) {
        var rows = new HashMap<Long, Integer>();
        for (int i = 0; i < arrivals.size(); i++) {
            var a = arrivals.get(i);
            if (!a.accepted() || a.receiptAtMs() == null || a.committedAtMs() == null) continue;
            if ((a.receiptAtMs() < startMs && a.committedAtMs() >= startMs)
                    || (a.receiptAtMs() < endMs && a.committedAtMs() >= endMs))
                rows.put(a.userId(), i + 1);
        }
        if (rows.isEmpty()) return List.of();
        return new NamedParameterJdbcTemplate(jdbc)
                .query(
                        """
                SELECT o.user_id, u.bucket_no, b.first_unit_no, UNIX_TIMESTAMP(b.created_at)*1000
                FROM fulfillment_orders o
                JOIN stock_units u ON u.order_id=o.id AND u.campaign_id=o.campaign_id
                JOIN stock_unit_replenishments b ON b.campaign_id=u.campaign_id AND b.bucket_no=u.bucket_no
                    AND u.unit_no>=b.first_unit_no AND u.unit_no<b.first_unit_no+b.unit_count
                WHERE o.campaign_id=:campaign AND o.user_id IN (:users)
                ORDER BY o.user_id
                """,
                        Map.of("campaign", campaign, "users", rows.keySet()),
                        (rs, i) ->
                                new StockSource(
                                        rows.get(rs.getLong(1)),
                                        rs.getInt(2),
                                        rs.getInt(3),
                                        rs.getLong(4)));
    }

    private MixedCommitSnapshots(long hotStart, int seconds, ClientClock clock) {
        this.clock = clock;
        // 与 throughputSegment 的整数毫秒窗口一致。
        long origin = hotStart - Math.floorMod(clock.epochNanos(hotStart), 1_000_000L);
        start = origin + TimeUnit.SECONDS.toNanos(10);
        end = origin + TimeUnit.SECONDS.toNanos(seconds - 10);
    }

    static MixedCommitSnapshots schedule(
            ScheduledExecutorService monitor,
            JdbcTemplate jdbc,
            long campaign,
            long hotStart,
            int seconds,
            ClientClock clock) {
        return schedule(monitor, jdbc, campaign, hotStart, seconds, clock, List.of(), 0);
    }

    static MixedCommitSnapshots schedule(
            ScheduledExecutorService monitor,
            JdbcTemplate jdbc,
            long campaign,
            long hotStart,
            int seconds,
            ClientClock clock,
            List<Account> users,
            int rate) {
        var probe = new MixedCommitSnapshots(hotStart, seconds, clock);
        for (long edge : new long[] {probe.start, probe.end}) {
            var jobs = edge == probe.start ? probe.startJobs : probe.endJobs;
            // 计划只用于选取范围。是否已派发仍用实际 sentNanos 判断。
            int to = (edge == probe.start ? 10 : seconds - 10) * rate;
            int width = Math.min(300, (rate + 1) / 2);
            Range wide = range(users, to, width);
            Range narrow = range(users, to, Math.min(120, width));
            var covered = new AtomicBoolean();
            // 提前排入同一单线程采样器，定时器晚唤醒时已到期的轻读可连续执行。
            // 每次只做一条普通读，不自旋、不占用连接等待；完整后读出现即跳过剩余轻读。
            for (int ms :
                    new int[] {
                        -120, -55, -32, -18, -17, -16, -15, -14, -13, -12, -11, -10, -9, -8, -7, -6,
                        -5, -4, -3, -2, -1, 0, 6, 12, 32
                    }) {
                boolean count = ms == -120 || ms == -55 || ms == 12 || ms == 32;
                boolean near = ms >= -18 && ms <= 0;
                Range range = count ? null : near ? narrow : wide;
                long delay = edge + TimeUnit.MILLISECONDS.toNanos(ms) - System.nanoTime();
                jobs.add(
                        monitor.schedule(
                                () -> {
                                    if (near && covered.get()) return null;
                                    Read sample = read(jdbc, campaign, count, range);
                                    if (!count && sample.before >= edge) covered.set(true);
                                    return sample;
                                },
                                delay,
                                TimeUnit.NANOSECONDS));
            }
        }
        return probe;
    }

    private static Range range(List<Account> users, int to, int width) {
        return width > 0 && to >= width && to <= users.size()
                ? new Range(users.get(to - width).id(), users.get(to - 1).id())
                : null;
    }

    private static Read read(JdbcTemplate jdbc, long campaign, boolean count, Range range) {
        String sql = count ? DONE : range == null ? PENDING : WITH_ORDERS;
        Object[] args =
                range == null
                        ? new Object[] {campaign}
                        : new Object[] {campaign, campaign, range.first, range.last};
        long before = System.nanoTime();
        var pending = new HashSet<Long>();
        var orders = new HashSet<Long>();
        return jdbc.query(
                sql,
                rs -> {
                    if (!rs.next()) throw new IllegalStateException("缺少主库时钟");
                    long dbUs = rs.getLong(1);
                    Long done = count ? rs.getLong(2) : null;
                    if (!count)
                        do {
                            long user = rs.getLong(2);
                            if (!rs.wasNull()) (rs.getBoolean(3) ? orders : pending).add(user);
                        } while (rs.next());
                    // 到达最后一行时已取得整份只读快照。
                    return new Read(
                            before,
                            System.nanoTime(),
                            dbUs,
                            done,
                            count ? null : pending,
                            range,
                            orders);
                },
                args);
    }

    Report report(List<Sample> sent, boolean audited, long target) throws Exception {
        var first = edge(10, start, clock, sent, completed(startJobs), audited);
        var last =
                edge(
                        10 + TimeUnit.NANOSECONDS.toSeconds(end - start),
                        end,
                        clock,
                        sent,
                        completed(endJobs),
                        audited);
        return compare(first, last, audited, target);
    }

    private static List<Read> completed(List<ScheduledFuture<Read>> jobs) throws Exception {
        var reads = new ArrayList<Read>();
        for (var job : jobs) {
            var read = job.get();
            if (read != null) reads.add(read);
        }
        return reads;
    }

    static Report compare(Edge first, Edge last, boolean audited, long target) {
        if (audited
                && ((first.orderEvidence != null && !first.orderEvidence.consistent)
                        || (last.orderEvidence != null && !last.orderEvidence.consistent)
                        || first.received > last.received
                        || first.second >= last.second
                        || (first.doneMin != null
                                && last.doneMax != null
                                && first.doneMin > last.doneMax)))
            return new Report(first, last, null, null, "CONFLICT");
        if (!audited || !first.bounded() || !last.bounded())
            return new Report(
                    first, last, null, null, audited ? "UNBOUNDED" : "HOT_AUDIT_INCOMPLETE");
        long min = last.doneMin - first.doneMax, max = last.doneMax - first.doneMin;
        String verdict =
                min >= target && last.outstandingMax <= first.outstandingMin
                        ? "CONFIRMED"
                        : max < target || last.outstandingMin > first.outstandingMax
                                ? "SHORTFALL"
                                : "INCONCLUSIVE";
        return new Report(first, last, min, max, verdict);
    }

    static Edge edge(long second, long at, ClientClock clock, List<Sample> sent, List<Read> reads) {
        return edge(second, at, clock, sent, reads, false);
    }

    static Edge edge(
            long second,
            long at,
            ClientClock clock,
            List<Sample> sent,
            List<Read> reads,
            boolean audited) {
        var received = sent.stream().filter(s -> s.valid() && s.receivedNanos() < at).toList();
        var observed = new ArrayList<Reading>();
        Long floor = null, ceiling = null, low = null, high = null;
        Read prior = null, next = null;
        for (var r : reads) {
            observed.add(
                    new Reading(
                            Math.floorDiv(r.before - at, 1000),
                            Math.ceilDiv(r.after - at, 1000),
                            r.dbUs,
                            r.done,
                            r.pending == null ? null : r.pending.size(),
                            r.range == null ? null : r.orders.size(),
                            r.range == null ? null : r.range.last - r.range.first + 1));
            if (r.after < at) {
                if (r.done != null) floor = r.done;
                else {
                    prior = r;
                    // 早于读开始就已收到回执且不在待办集中，必然已完成。其余均计入积压上界。
                    long visible =
                            received.stream()
                                    .filter(
                                            s ->
                                                    s.receivedNanos() < r.before
                                                            && !r.pending.contains(s.user()))
                                    .count();
                    high = received.size() - visible;
                    if (floor != null) floor = Math.max(floor, visible);
                }
            } else if (r.before >= at) {
                if (r.done != null) {
                    if (ceiling == null) ceiling = r.done;
                } else if (low == null) {
                    next = r;
                    low = received.stream().filter(s -> r.pending.contains(s.user())).count();
                }
            }
        }
        // 仅量测完整落在边界两侧的相邻待办读。gap 是两次读之间的空档，span 另包含两次往返。
        Long gap =
                prior == null || next == null
                        ? null
                        : Math.ceilDiv(next.before - prior.after, 1000);
        Long span =
                prior == null || next == null
                        ? null
                        : Math.ceilDiv(next.after - prior.before, 1000);
        var original =
                new Edge(
                        second,
                        clock.epochNanos(at) / 1000,
                        received.size(),
                        floor,
                        ceiling,
                        low,
                        high,
                        observed,
                        null,
                        gap,
                        span);
        if (!audited || !original.bounded() || reads.stream().noneMatch(r -> r.range != null))
            return original;
        return tighten(original, at, sent, reads);
    }

    // 只用于逐人审计通过的单活动本地发券。订单与 DONE 同事务写入，且不会倒退。
    private static Edge tighten(Edge original, long at, List<Sample> sent, List<Read> reads) {
        var users = new HashSet<Long>();
        var completed = new HashSet<Long>();
        var incomplete = new HashSet<Long>();
        var observedOrders = new HashSet<Long>();
        boolean consistent = true;
        for (var s : sent) {
            if (!s.valid()
                    || s.sentNanos() == 0
                    || s.sentNanos() > s.receivedNanos()
                    || !users.add(s.user())) consistent = false;
            if (s.sentNanos() >= at) incomplete.add(s.user());
        }
        long lastCount = 0, previousEnd = Long.MIN_VALUE;
        for (var r : reads) {
            if (r.before < at && r.after >= at) continue;
            // 采样器串行执行，重叠或倒序的读不能用于证明订单状态单调。
            if (r.after < r.before || r.before < previousEnd) consistent = false;
            previousEnd = r.after;
            if (r.done != null) {
                if (r.done < lastCount || r.done < observedOrders.size() || r.done > sent.size())
                    consistent = false;
                lastCount = r.done;
                continue;
            }
            if (!users.containsAll(r.pending) || !users.containsAll(r.orders)) consistent = false;
            observedOrders.addAll(r.orders);
            if (!Collections.disjoint(observedOrders, r.pending)) consistent = false;
            if (r.range != null) {
                if (r.range.first > r.range.last || !r.orders.stream().allMatch(r.range::covers))
                    consistent = false;
                for (long user : observedOrders) {
                    if (r.range.covers(user) && !r.orders.contains(user)) consistent = false;
                }
            }
            for (var s : sent) {
                if (r.range == null || !r.range.covers(s.user())) continue;
                boolean present = r.orders.contains(s.user()) || r.pending.contains(s.user());
                if ((present && s.sentNanos() > r.after)
                        || (!present && s.receivedNanos() < r.before)) consistent = false;
            }
            if (r.after < at) {
                completed.addAll(r.orders);
                for (var s : sent) {
                    if (s.receivedNanos() < r.before && !r.pending.contains(s.user()))
                        completed.add(s.user());
                }
            } else {
                incomplete.addAll(r.pending);
                // 仅在实际查过的范围内才能用“未查到”证明尚未提交。
                if (r.range != null)
                    for (var s : sent) {
                        if (r.range.covers(s.user()) && !r.orders.contains(s.user()))
                            incomplete.add(s.user());
                    }
            }
        }
        long beforeDone = Math.max(original.doneMin, completed.size());
        long atMostDone = Math.min(original.doneMax, sent.size() - incomplete.size());
        long low = 0, high = 0;
        for (var s : sent)
            if (s.receivedNanos() < at) {
                if (incomplete.contains(s.user())) low++;
                if (!completed.contains(s.user())) high++;
            }
        low = Math.max(original.outstandingMin, low);
        high = Math.min(original.outstandingMax, high);
        consistent &=
                Collections.disjoint(completed, incomplete)
                        && beforeDone <= atMostDone
                        && low <= high;
        var evidence =
                new OrderEvidence(
                        completed.size(),
                        incomplete.size(),
                        original.doneMin,
                        original.doneMax,
                        original.outstandingMin,
                        original.outstandingMax,
                        consistent);
        return new Edge(
                original.second,
                original.clientEpochUs,
                original.received,
                consistent ? beforeDone : null,
                consistent ? atMostDone : null,
                consistent ? low : null,
                consistent ? high : null,
                original.reads,
                evidence,
                original.gapUs,
                original.spanUs);
    }
}

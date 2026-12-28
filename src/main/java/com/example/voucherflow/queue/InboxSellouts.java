package com.example.voucherflow.queue;

import com.example.voucherflow.queue.mapper.ClaimInboxAdmissionMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.Arrays;
import java.util.concurrent.ConcurrentHashMap;

/** 已封存活动的精确收据集合。只在写事务结束后，或独立回查线程上装载。 */
final class InboxSellouts {
    static final int MAX_RECEIPTS = 8192;
    private static final int MAX_CAMPAIGNS = 32;

    record Snapshot(long[] owners) {
        boolean complete() {
            return owners != null;
        }

        boolean accepted(long user) {
            return Arrays.binarySearch(owners, user) >= 0;
        }
    }

    private final ClaimInboxAdmissionMapper inbox;
    private final ConcurrentHashMap<Long, Snapshot> snapshots = new ConcurrentHashMap<>();
    private final Counter loaded;
    private final Counter fallback;

    InboxSellouts(ClaimInboxAdmissionMapper inbox, MeterRegistry metrics) {
        this.inbox = inbox;
        loaded = metrics.counter("vf.claim.inbox.sellout.snapshots");
        fallback = metrics.counter("vf.claim.inbox.sellout.fallback");
    }

    Snapshot get(long campaign) {
        return snapshots.get(campaign);
    }

    Snapshot load(long campaign) {
        var snapshot = snapshots.computeIfAbsent(campaign, this::read);
        if (snapshot != null && snapshots.size() > MAX_CAMPAIGNS) {
            snapshots.keySet().stream()
                    .filter(id -> id != campaign)
                    .findFirst()
                    .ifPresent(snapshots::remove);
        }
        return snapshot;
    }

    private Snapshot read(long campaign) {
        // 同一条主库语句关联标记与全部已受理申请，包括 DONE 和尚未终结的 PENDING。
        var rows = inbox.sealedReceipts(campaign, MAX_RECEIPTS + 1);
        if (rows.isEmpty()) return null;
        if (rows.size() > MAX_RECEIPTS) {
            // 截断的集合不能判断某位用户未申请。仅记住封存状态，按用户批量回查。
            fallback.increment();
            return new Snapshot(null);
        }
        var owners = new long[rows.size()];
        for (int i = 0; i < rows.size(); i++) {
            var row = rows.get(i);
            if (!ClaimCommand.idFor(campaign, row.userId()).toString().equals(row.claimId())) {
                throw new IllegalStateException("Invalid sealed inbox receipt");
            }
            owners[i] = row.userId();
        }
        Arrays.sort(owners);
        loaded.increment();
        return new Snapshot(owners);
    }
}

package com.example.voucherflow.queue;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.queue.mapper.ClaimInboxAdmissionMapper;
import com.example.voucherflow.queue.mapper.ClaimInboxAdmissionMapper.Owner;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.springframework.dao.DataAccessException;

/** 主库回查只读已提交的领取号。开启合批时每个实例至多一个回查正在借用连接。 */
final class InboxReceiptLookup implements AutoCloseable {
    private static final int MAX_BATCH = 64;

    enum Receipt {
        ACCEPTED,
        MISSING,
        SOLD_OUT
    }

    private record Key(long campaign, long user, UUID claim) {}

    private static final class Request {
        final Key key;
        final CompletableFuture<Receipt> result = new CompletableFuture<>();
        int callers;

        Request(Key key) {
            this.key = key;
        }

        void finish(boolean accepted, boolean sealed) {
            result.complete(
                    accepted ? Receipt.ACCEPTED : sealed ? Receipt.SOLD_OUT : Receipt.MISSING);
        }
    }

    private final ClaimInboxAdmissionMapper inbox;
    private final BrokerClaimAdmissions broker;
    private final long waitMillis;
    private final InboxBorrowTiming borrow;
    private final DistributionSummary rows;
    private final Counter overloaded;
    private final Counter timeouts;
    private final Counter joined;
    private final InboxSellouts sellouts;
    private final ArrayBlockingQueue<Request> queue = new ArrayBlockingQueue<>(256);
    private final Map<Key, Request> waiting = new HashMap<>();
    private List<Request> reading = List.of();
    private final Thread worker;
    private volatile boolean closed;

    InboxReceiptLookup(
            ClaimInboxAdmissionMapper inbox,
            MeterRegistry metrics,
            long waitMillis,
            boolean batched) {
        this(inbox, metrics, waitMillis, batched, null);
    }

    InboxReceiptLookup(
            ClaimInboxAdmissionMapper inbox,
            MeterRegistry metrics,
            long waitMillis,
            boolean batched,
            InboxSellouts sellouts) {
        this(inbox, metrics, waitMillis, batched, sellouts, null);
    }

    InboxReceiptLookup(BrokerClaimAdmissions broker, MeterRegistry metrics, long waitMillis) {
        this(null, metrics, waitMillis, true, null, broker);
    }

    private InboxReceiptLookup(
            ClaimInboxAdmissionMapper inbox,
            MeterRegistry metrics,
            long waitMillis,
            boolean batched,
            InboxSellouts sellouts,
            BrokerClaimAdmissions broker) {
        this.inbox = inbox;
        this.broker = broker;
        this.sellouts = sellouts;
        this.waitMillis = waitMillis;
        borrow = broker == null ? new InboxBorrowTiming(metrics, "lookup") : null;
        var prefix =
                broker == null ? "vf.claim.inbox.admission.lookup." : "vf.claim.broker.lookup.";
        rows = metrics.summary(prefix + "rows");
        overloaded = metrics.counter(prefix + "overloaded");
        timeouts = metrics.counter(prefix + "timeouts");
        joined = metrics.counter(prefix + "joined");
        metrics.gauge(prefix + "depth", queue, ArrayBlockingQueue::size);
        worker =
                batched || sellouts != null
                        ? Thread.ofPlatform()
                                .daemon()
                                .name(
                                        broker == null
                                                ? "vf-inbox-receipt-lookup"
                                                : "vf-broker-receipt-lookup")
                                .start(this::run)
                        : null;
    }

    boolean check(long campaign, long user, UUID claim) {
        return receipt(campaign, user, claim) == Receipt.ACCEPTED;
    }

    Receipt receipt(long campaign, long user, UUID claim) {
        if (sellouts != null) {
            var snapshot = sellouts.get(campaign);
            if (snapshot != null && snapshot.complete()) {
                if (!claim.equals(ClaimCommand.idFor(campaign, user))) throw unknown();
                return snapshot.accepted(user) ? Receipt.ACCEPTED : Receipt.SOLD_OUT;
            }
        }
        if (worker == null) {
            rows.record(1);
            try {
                return borrow.measure(
                                () -> inbox.previouslyAccepted(campaign, user, claim.toString()))
                        ? Receipt.ACCEPTED
                        : Receipt.MISSING;
            } catch (DataAccessException unavailable) {
                throw new BusinessException(ErrorCode.SYSTEM_BUSY);
            }
        }
        var key = new Key(campaign, user, claim);
        Request request;
        synchronized (waiting) {
            if (closed) throw unknown();
            request = waiting.get(key);
            if (request == null || request.result.isDone()) {
                request = new Request(key);
                if (!queue.offer(request)) {
                    overloaded.increment();
                    throw unknown();
                }
                waiting.put(key, request);
            } else {
                joined.increment();
            }
            request.callers++;
        }
        try {
            return request.result.get(waitMillis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw unknown();
        } catch (TimeoutException timeout) {
            timeouts.increment();
            throw unknown();
        } catch (ExecutionException failure) {
            throw unknown();
        } finally {
            synchronized (waiting) {
                // 一个调用者超时不能取消其他调用者仍在等待的同一条主库回查。
                if (--request.callers == 0) {
                    waiting.remove(key, request);
                    if (request.result.cancel(false)) queue.remove(request);
                }
            }
        }
    }

    private void run() {
        try {
            while (!closed) {
                var batch = new ArrayList<Request>(MAX_BATCH);
                batch.add(queue.take());
                // 仅 Broker 限流回查短暂收集同批请求。已有积压或 SQL 入口直接取走。
                if (broker != null && queue.isEmpty() && waitMillis > 12) Thread.sleep(6);
                queue.drainTo(batch, MAX_BATCH - 1);
                if (sellouts != null) {
                    resolveMixed(batch);
                    continue;
                }
                var campaigns = new LinkedHashMap<Long, List<Request>>();
                for (var request : batch) {
                    if (!request.result.isDone())
                        campaigns
                                .computeIfAbsent(request.key.campaign, ignored -> new ArrayList<>())
                                .add(request);
                }
                campaigns.forEach(this::resolve);
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } finally {
            close();
        }
    }

    private void resolveMixed(List<Request> requests) {
        if (closed) return;
        try {
            var owners = new LinkedHashMap<Owner, Request>();
            var campaigns = new LinkedHashSet<Long>();
            for (var request : requests) {
                if (request.result.isDone()) continue;
                var key = request.key;
                if (!key.claim.equals(ClaimCommand.idFor(key.campaign, key.user))) {
                    request.result.completeExceptionally(unknown());
                    continue;
                }
                // 等待回查线程期间，上一批可能已经装载了该活动的完整快照。
                var cached = sellouts.get(key.campaign);
                if (cached != null && cached.complete()) {
                    request.finish(cached.accepted(key.user), true);
                    continue;
                }
                owners.put(new Owner(key.campaign, key.user), request);
                campaigns.add(key.campaign);
            }
            if (owners.isEmpty()) return;
            rows.record(owners.size());
            var sealed = new HashSet<Long>();
            var found = new HashMap<Owner, String>();
            for (var row :
                    borrow.measure(
                            () ->
                                    inbox.receiptsAndSellouts(
                                            List.copyOf(owners.keySet()),
                                            List.copyOf(campaigns)))) {
                if (row.userId() == null && row.claimId() == null) {
                    if (!campaigns.contains(row.campaignId()) || !sealed.add(row.campaignId()))
                        throw unknown();
                } else {
                    if (row.userId() == null || row.claimId() == null) throw unknown();
                    var owner = new Owner(row.campaignId(), row.userId());
                    if (!owners.containsKey(owner) || found.put(owner, row.claimId()) != null)
                        throw unknown();
                }
            }
            // 仅对已封存活动装载快照。超大活动直接使用同一条 SQL 查出的本人记录，不用截断集合判否。
            var snapshots = new HashMap<Long, InboxSellouts.Snapshot>();
            for (long campaign : sealed) {
                try {
                    snapshots.put(campaign, sellouts.load(campaign));
                } catch (RuntimeException failure) {
                    // 仅让本活动的请求进入未知状态，不影响同批的其他活动。
                    snapshots.put(campaign, null);
                }
            }
            owners.forEach(
                    (owner, request) -> {
                        var stored = found.get(owner);
                        var snapshot = snapshots.get(owner.campaignId());
                        boolean marked = sealed.contains(owner.campaignId());
                        if ((stored != null && !request.key.claim.toString().equals(stored))
                                || (marked && snapshot == null)
                                || (snapshot != null
                                        && snapshot.complete()
                                        && snapshot.accepted(owner.userId()) != (stored != null))) {
                            request.result.completeExceptionally(unknown());
                        } else {
                            request.finish(stored != null, marked);
                        }
                    });
        } catch (RuntimeException unavailable) {
            for (var request : requests) request.result.completeExceptionally(unavailable);
        }
    }

    private void resolve(long campaign, List<Request> requests) {
        if (closed) return;
        try {
            if (broker != null) {
                // 同号只共享尚未开始的查询。确认可能在 SELECT 读到空结果后提交，
                // 新请求必须排入下一批，不能继承旧的未命中结果。
                synchronized (waiting) {
                    if (closed) return;
                    reading = requests;
                    for (var request : requests) waiting.remove(request.key, request);
                }
            }
            var users =
                    requests.stream()
                            .filter(r -> !r.result.isDone())
                            .map(r -> r.key.user)
                            .distinct()
                            .toList();
            if (users.isEmpty()) return;
            rows.record(users.size());
            var found = new HashMap<Long, String>();
            var matches =
                    broker == null
                            ? borrow.measure(() -> inbox.existing(campaign, users))
                            : broker.confirmedForCampaign(campaign, users);
            for (var row : matches) {
                if (row.claimId() == null
                        || !users.contains(row.userId())
                        || found.put(row.userId(), row.claimId()) != null)
                    throw new IllegalStateException("Invalid inbox receipt");
            }
            for (var request : requests) {
                String stored = found.get(request.key.user);
                if (stored == null) request.finish(false, false);
                else if (request.key.claim.toString().equals(stored)) request.finish(true, false);
                else request.result.completeExceptionally(unknown());
            }
        } catch (RuntimeException unavailable) {
            // 失败和主库确定未命中必须区分，避免将未知结果返回为队满拒绝。
            for (var request : requests) request.result.completeExceptionally(unavailable);
        } finally {
            if (broker != null) {
                synchronized (waiting) {
                    reading = List.of();
                }
            }
        }
    }

    private static BusinessException unknown() {
        return new BusinessException(ErrorCode.RESULT_UNKNOWN);
    }

    @Override
    public void close() {
        synchronized (waiting) {
            if (closed) return;
            closed = true;
            for (var request : waiting.values()) request.result.completeExceptionally(unknown());
            for (var request : reading) request.result.completeExceptionally(unknown());
            queue.clear();
        }
        if (worker != null && worker != Thread.currentThread()) worker.interrupt();
    }
}

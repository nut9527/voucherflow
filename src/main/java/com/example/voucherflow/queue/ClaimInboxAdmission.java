package com.example.voucherflow.queue;

import com.example.voucherflow.campaign.CampaignPolicy;
import com.example.voucherflow.campaign.mapper.CampaignMapper;
import com.example.voucherflow.campaign.model.CampaignPhase;
import com.example.voucherflow.campaign.model.CampaignRow;
import com.example.voucherflow.campaign.model.CampaignStatus;
import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.infrastructure.HttpObservation;
import com.example.voucherflow.protection.AdmissionException;
import com.example.voucherflow.queue.mapper.ClaimInboxAdmissionMapper;
import com.example.voucherflow.queue.mapper.ClaimInboxAdmissionMapper.Admission;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PreDestroy;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.dao.PessimisticLockingFailureException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/** MySQL inbox admission. A receipt can be issued only for a committed inbox row. */
@Service
public final class ClaimInboxAdmission {
    private record Key(long campaignId, long userId, UUID claimId) {
        static Key of(long campaignId, long userId) {
            return new Key(campaignId, userId, ClaimCommand.idFor(campaignId, userId));
        }
    }

    private record Pending(
            Key key,
            long queuedAt,
            CompletableFuture<UUID> outcome,
            InboxSignalTiming signal,
            HttpObservation.Trace trace) {
        Pending(Key key) {
            this(
                    key,
                    System.nanoTime(),
                    new CompletableFuture<>(),
                    InboxSignalTiming.start(),
                    HttpObservation.current());
        }
    }

    private record Stored(Set<UUID> accepted, int inserted, boolean soldOut) {
        Stored(Set<UUID> accepted, int inserted) {
            this(accepted, inserted, false);
        }
    }

    private static final Logger log = LoggerFactory.getLogger(ClaimInboxAdmission.class);
    private static final int WRITER_THREADS = 4;
    private static final int REGULAR_BATCH = 16;
    private static final int BACKLOG_BATCH = 32;
    private static final long REPLAY_WAIT_MS = 100;
    private final ClaimInboxAdmissionMapper inbox;
    private final CampaignMapper campaigns;
    private final CampaignPolicy policy;
    private final TransactionTemplate tx;
    private final Clock clock;
    private final int batchSize;
    private final int collectUntil;
    private final long batchWindowNanos;
    private final long waitMillis;
    private final ArrayBlockingQueue<Pending> queue = new ArrayBlockingQueue<>(256);
    private final Object collector = new Object();
    private final ConcurrentHashMap<Key, Pending> pending = new ConcurrentHashMap<>();
    private final ExecutorService writers;
    private final DistributionSummary batchRows;
    private final Timer queueTime;
    private final Timer commitTime;
    private final InboxBorrowTiming writerBorrow;
    private final InboxReceiptLookup lookup;
    private final InboxSellouts sellouts;
    private final Counter soldOutRejections;
    private final Counter soldOutReplays;
    private final boolean withdrawOnTimeout;
    private final Counter withdrawn;
    private final Counter admitted;
    private final boolean integrated;
    private final Counter combinedLookups;
    private final Counter freshBatches;
    private final Counter joinedReplays;
    private final Map<String, Counter> rejections = new HashMap<>();
    private InboxWakeup wakeup;
    private volatile boolean stopping;

    @Autowired
    public ClaimInboxAdmission(
            ClaimInboxAdmissionMapper inbox,
            CampaignMapper campaigns,
            CampaignPolicy policy,
            PlatformTransactionManager transactions,
            ClaimQueueProperties config,
            Clock clock,
            MeterRegistry metrics,
            @Value("${voucherflow.messaging.inbox-producer-enabled:false}") boolean enabled,
            @Value("${voucherflow.messaging.inbox-admission-batch-size:16}") int batchSize,
            @Value("${voucherflow.messaging.inbox-admission-batch-window-ms:5}")
                    int batchWindowMillis,
            @Value("${voucherflow.messaging.inbox-batch-lookup:false}") boolean batchLookup,
            @Value("${voucherflow.messaging.integrated-claim-flow:false}") boolean integrated,
            @Value("${voucherflow.messaging.inbox-sellout-enabled:false}") boolean protectSellout) {
        this(
                inbox,
                campaigns,
                policy,
                admissionTransaction(transactions),
                config,
                clock,
                metrics,
                enabled,
                batchSize,
                batchWindowMillis,
                batchLookup,
                integrated,
                protectSellout);
    }

    @Autowired(required = false)
    void setWakeup(InboxWakeup wakeup) {
        this.wakeup = wakeup;
    }

    ClaimInboxAdmission(
            ClaimInboxAdmissionMapper inbox,
            CampaignMapper campaigns,
            CampaignPolicy policy,
            PlatformTransactionManager transactions,
            ClaimQueueProperties config,
            Clock clock,
            MeterRegistry metrics,
            boolean enabled,
            int batchSize,
            int batchWindowMillis,
            boolean batchLookup,
            boolean integrated) {
        this(
                inbox,
                campaigns,
                policy,
                transactions,
                config,
                clock,
                metrics,
                enabled,
                batchSize,
                batchWindowMillis,
                batchLookup,
                integrated,
                false);
    }

    ClaimInboxAdmission(
            ClaimInboxAdmissionMapper inbox,
            CampaignMapper campaigns,
            CampaignPolicy policy,
            PlatformTransactionManager transactions,
            ClaimQueueProperties config,
            Clock clock,
            MeterRegistry metrics,
            boolean enabled,
            int batchSize,
            int batchWindowMillis) {
        this(
                inbox,
                campaigns,
                policy,
                transactions,
                config,
                clock,
                metrics,
                enabled,
                batchSize,
                batchWindowMillis,
                false,
                false);
    }

    ClaimInboxAdmission(
            ClaimInboxAdmissionMapper inbox,
            CampaignMapper campaigns,
            CampaignPolicy policy,
            TransactionTemplate tx,
            ClaimQueueProperties config,
            Clock clock,
            MeterRegistry metrics,
            boolean enabled,
            int batchSize,
            int batchWindowMillis) {
        this(
                inbox,
                campaigns,
                policy,
                tx,
                config,
                clock,
                metrics,
                enabled,
                batchSize,
                batchWindowMillis,
                false);
    }

    ClaimInboxAdmission(
            ClaimInboxAdmissionMapper inbox,
            CampaignMapper campaigns,
            CampaignPolicy policy,
            TransactionTemplate tx,
            ClaimQueueProperties config,
            Clock clock,
            MeterRegistry metrics,
            boolean enabled,
            int batchSize,
            int batchWindowMillis,
            boolean batchLookup) {
        this(
                inbox,
                campaigns,
                policy,
                tx,
                config,
                clock,
                metrics,
                enabled,
                batchSize,
                batchWindowMillis,
                batchLookup,
                false);
    }

    ClaimInboxAdmission(
            ClaimInboxAdmissionMapper inbox,
            CampaignMapper campaigns,
            CampaignPolicy policy,
            TransactionTemplate tx,
            ClaimQueueProperties config,
            Clock clock,
            MeterRegistry metrics,
            boolean enabled,
            int batchSize,
            int batchWindowMillis,
            boolean batchLookup,
            boolean integrated) {
        this(
                inbox,
                campaigns,
                policy,
                tx,
                config,
                clock,
                metrics,
                enabled,
                batchSize,
                batchWindowMillis,
                batchLookup,
                integrated,
                false);
    }

    private ClaimInboxAdmission(
            ClaimInboxAdmissionMapper inbox,
            CampaignMapper campaigns,
            CampaignPolicy policy,
            TransactionTemplate tx,
            ClaimQueueProperties config,
            Clock clock,
            MeterRegistry metrics,
            boolean enabled,
            int batchSize,
            int batchWindowMillis,
            boolean batchLookup,
            boolean integrated,
            boolean protectSellout) {
        int limit = integrated ? BACKLOG_BATCH : REGULAR_BATCH;
        if (batchSize < 1 || batchSize > limit || batchWindowMillis < 0 || batchWindowMillis > 5) {
            throw new IllegalArgumentException(
                    "Inbox admission batch must be 1–" + limit + " entries and 0–5 ms");
        }
        if (enabled && config.ticketSecret().getBytes(StandardCharsets.UTF_8).length < 32) {
            throw new IllegalArgumentException(
                    "VF_CLAIM_TICKET_SECRET requires at least 32 bytes for inbox admission");
        }
        this.inbox = inbox;
        this.campaigns = campaigns;
        this.policy = policy;
        this.tx = tx;
        this.clock = clock;
        this.batchSize = batchSize;
        collectUntil = Math.min(batchSize, REGULAR_BATCH);
        batchWindowNanos = TimeUnit.MILLISECONDS.toNanos(batchWindowMillis);
        waitMillis = Math.max(1, config.requestTimeout().toMillis());
        batchRows = metrics.summary("vf.claim.inbox.admission.batch.rows");
        queueTime = metrics.timer("vf.claim.inbox.admission.queue.time");
        commitTime = metrics.timer("vf.claim.inbox.admission.commit.time");
        admitted = metrics.counter("vf.claim.inbox.admission.committed");
        this.integrated = integrated;
        combinedLookups = metrics.counter("vf.claim.inbox.admission.combined");
        freshBatches = metrics.counter("vf.claim.inbox.admission.fresh");
        joinedReplays = metrics.counter("vf.claim.inbox.admission.replay.joined");
        for (String reason : List.of("queue_full", "stopping", "slots_unavailable")) {
            rejections.put(
                    reason, metrics.counter("vf.claim.inbox.admission.rejected", "reason", reason));
        }
        metrics.gauge("vf.claim.inbox.admission.queue.depth", queue, ArrayBlockingQueue::size);
        writerBorrow = new InboxBorrowTiming(metrics, "writer");
        sellouts = enabled && protectSellout ? new InboxSellouts(inbox, metrics) : null;
        soldOutRejections = metrics.counter("vf.claim.inbox.sellout.rejected");
        soldOutReplays = metrics.counter("vf.claim.inbox.sellout.replayed");
        lookup =
                new InboxReceiptLookup(
                        inbox, metrics, waitMillis, enabled && batchLookup, sellouts);
        withdrawOnTimeout = enabled && batchLookup;
        withdrawn = metrics.counter("vf.claim.inbox.admission.withdrawn");
        writers =
                enabled
                        ? Executors.newFixedThreadPool(
                                WRITER_THREADS,
                                Thread.ofPlatform()
                                        .daemon()
                                        .name("vf-inbox-admission-writer-", 0)
                                        .factory())
                        : null;
        if (writers != null) {
            for (int i = 0; i < WRITER_THREADS; i++) writers.execute(this::writeBatches);
        }
    }

    private static TransactionTemplate admissionTransaction(
            PlatformTransactionManager transactions) {
        var tx = new TransactionTemplate(transactions);
        tx.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        return tx;
    }

    public UUID submit(long campaignId, long userId) {
        var key = Key.of(campaignId, userId);
        if (writers == null || stopping) return checkedReceipt(key, ErrorCode.SYSTEM_BUSY);
        if (sealed(campaignId) && recoverAfterThrottle(campaignId, userId)) return key.claimId;
        var candidate = new Pending(key);
        var entry = pending.putIfAbsent(key, candidate);
        if (entry == null) {
            entry = candidate;
            boolean queued = queue.offer(entry);
            if (!queued || (stopping && queue.remove(entry))) {
                // Resolve the original receipt before waking callers that joined this submission.
                RuntimeException failure = null;
                try {
                    boolean accepted =
                            queued ? previouslyAccepted(campaignId, userId) : checkWhenFull(key);
                    if (!accepted)
                        failure =
                                AdmissionException.throttled(
                                        1_000, queued ? "stopping" : "queue_full");
                } catch (RuntimeException unavailable) {
                    failure = unavailable;
                }
                complete(entry, failure);
            }
        }
        var signal = entry.signal;
        long entered = signal == null ? 0 : System.nanoTime();
        try {
            var receipt = entry.outcome.get(waitMillis, TimeUnit.MILLISECONDS);
            if (signal != null) signal.returned(entered, System.nanoTime());
            return receipt;
        } catch (TimeoutException ex) {
            // Only the caller that removes this exact entry owns its completion. Once a writer
            // has taken it the transaction may still commit, even after a negative primary read.
            if (withdrawOnTimeout && queue.remove(entry)) {
                if (signal != null) signal.ignored("WITHDRAWN", System.nanoTime());
                withdrawn.increment();
                InboxBatchTiming.timeout(key.claimId, true);
                try {
                    var receipt = checkedReceipt(key, ErrorCode.RESULT_UNKNOWN);
                    complete(entry, null);
                    return receipt;
                } catch (RuntimeException failure) {
                    complete(entry, failure);
                    throw failure;
                }
            }
            if (signal != null) signal.ignored("TIMEOUT", System.nanoTime());
            InboxBatchTiming.timeout(key.claimId, false);
            return checkedReceipt(key, ErrorCode.RESULT_UNKNOWN);
        } catch (InterruptedException ex) {
            if (signal != null) signal.ignored("INTERRUPTED", System.nanoTime());
            Thread.currentThread().interrupt();
            throw new BusinessException(ErrorCode.RESULT_UNKNOWN);
        } catch (ExecutionException ex) {
            if (signal != null) {
                boolean full =
                        ex.getCause() instanceof AdmissionException error
                                && "queue_full".equals(error.scope());
                signal.ignored(full ? "QUEUE_FULL" : "FAILED", System.nanoTime());
            }
            // Count each caller's final rejection after receipt recovery, including joined callers.
            if (ex.getCause() instanceof AdmissionException rejected && rejected.status() == 429) {
                var counter = rejections.get(rejected.scope());
                if (counter != null) counter.increment();
            }
            if (ex.getCause() instanceof RuntimeException failure) throw failure;
            throw new BusinessException(ErrorCode.SYSTEM_BUSY);
        }
    }

    private boolean checkWhenFull(Key key) {
        ClaimIngressTiming.mark(ClaimIngressTiming.Stage.QUEUE_FULL_CHECK);
        try {
            return previouslyAccepted(key.campaignId, key.userId);
        } finally {
            ClaimIngressTiming.mark(ClaimIngressTiming.Stage.QUEUE_FULL_CHECKED);
        }
    }

    public boolean previouslyAccepted(long campaignId, long userId) {
        return lookup.check(campaignId, userId, ClaimCommand.idFor(campaignId, userId));
    }

    /** 只读当前进程已装载的封存标记，不在限流前访问数据库。 */
    public boolean sealed(long campaignId) {
        return sellouts != null && sellouts.get(campaignId) != null;
    }

    /** 限流不能覆盖本人已提交的回执。只有封存后确定未受理的申请才直接返回售罄。 */
    public boolean recoverAfterThrottle(long campaignId, long userId) {
        var key = Key.of(campaignId, userId);
        var active = pending.get(key);
        if (active != null) return awaitReplay(active);
        var receipt = lookup.receipt(campaignId, userId, key.claimId);
        if (receipt == InboxReceiptLookup.Receipt.ACCEPTED) {
            if (sealed(campaignId)) soldOutReplays.increment();
            return true;
        }
        if (receipt == InboxReceiptLookup.Receipt.SOLD_OUT) {
            soldOutRejections.increment();
            throw new BusinessException(ErrorCode.OUT_OF_STOCK);
        }
        // The original request may have entered the writer queue during the primary lookup.
        active = pending.get(key);
        return active != null && awaitReplay(active);
    }

    // A throttled caller may observe the original commit, but never enqueue or withdraw work.
    private boolean awaitReplay(Pending active) {
        joinedReplays.increment();
        try {
            active.outcome.get(Math.min(waitMillis, REPLAY_WAIT_MS), TimeUnit.MILLISECONDS);
            return true;
        } catch (TimeoutException | ExecutionException uncertain) {
            checkedReceipt(active.key, ErrorCode.RESULT_UNKNOWN);
            return true;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new BusinessException(ErrorCode.RESULT_UNKNOWN);
        }
    }

    private UUID checkedReceipt(Key key, ErrorCode unresolved) {
        try {
            if (previouslyAccepted(key.campaignId, key.userId)) return key.claimId;
        } catch (BusinessException unavailable) {
            log.debug("Inbox receipt check unavailable", unavailable);
        }
        throw new BusinessException(unresolved);
    }

    private void writeBatches() {
        try {
            while (!Thread.currentThread().isInterrupted()) {
                var batch = new ArrayList<Pending>(batchSize);
                var take = takeBatch(batch);
                if (batch.isEmpty()) return;
                var campaigns = new LinkedHashMap<Long, List<Pending>>();
                for (var entry : batch) {
                    campaigns
                            .computeIfAbsent(entry.key.campaignId, ignored -> new ArrayList<>())
                            .add(entry);
                }
                campaigns.values().forEach(entries -> persist(entries, true, take));
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }

    private InboxBatchTiming.Take takeBatch(List<Pending> batch) throws InterruptedException {
        synchronized (collector) {
            var first = queue.poll();
            // Let a closing service drain queued work while inactive writers exit within one idle
            // poll.
            while (first == null && !stopping) first = queue.poll(50, TimeUnit.MILLISECONDS);
            if (first == null) return null;
            var take = InboxBatchTiming.take(queue);
            batch.add(first);
            queue.drainTo(batch, batchSize - batch.size());
            long until = first.queuedAt + batchWindowNanos;
            // Drain up to the backlog limit, but never wait for the seventeenth request.
            while (!stopping && batch.size() < collectUntil) {
                long remaining = until - System.nanoTime();
                if (remaining <= 0) break;
                var next = queue.poll(remaining, TimeUnit.NANOSECONDS);
                if (next == null) break;
                batch.add(next);
                queue.drainTo(batch, batchSize - batch.size());
            }
            return take;
        }
    }

    private void persist(List<Pending> entries, boolean canRetry, InboxBatchTiming.Take take) {
        long start = System.nanoTime();
        for (var entry : entries) {
            long waited = start - entry.queuedAt;
            queueTime.record(waited, TimeUnit.NANOSECONDS);
            if (entry.signal != null) entry.signal.dequeued(waited);
        }
        batchRows.record(entries.size());
        var timing = InboxBatchTiming.start();
        String outcome = "error";
        try {
            Stored result;
            try (timing;
                    var batch = HttpObservation.batch()) {
                try {
                    result =
                            commitTime.record(
                                    () ->
                                            writerBorrow.measure(
                                                    () ->
                                                            tx.execute(
                                                                    status -> {
                                                                        if (timing != null)
                                                                            timing.began();
                                                                        var stored =
                                                                                accept(
                                                                                        entries,
                                                                                        timing);
                                                                        if (timing != null)
                                                                            timing.beforeCommit();
                                                                        return stored;
                                                                    })));
                } finally {
                    for (var entry : entries) batch.copyTo(entry.trace);
                }
            }
            if (result == null)
                throw new IllegalStateException("Inbox admission transaction returned no outcome");
            if (timing != null) timing.committed();
            outcome = "ok";
            admitted.increment(result.inserted);
            if (result.soldOut) {
                resolveSellout(entries);
                return;
            }
            var unaccepted = finishAccepted(entries, result.accepted, timing, !canRetry);
            if (result.inserted > 0 && wakeup != null) {
                try {
                    wakeup.committed(entries.getFirst().key.campaignId, result.inserted);
                } catch (RuntimeException unavailable) {
                    // Delivery is optional. The workers still scan durable inbox rows.
                    log.debug("Inbox wakeup unavailable", unavailable);
                }
            }
            if (!unaccepted.isEmpty()) {
                failUnresolved(
                        unaccepted, AdmissionException.throttled(1_000, "slots_unavailable"));
            }
        } catch (DuplicateKeyException ex) {
            outcome = "duplicate";
            retryRolledBack(entries, canRetry);
        } catch (PessimisticLockingFailureException ex) {
            // MySQL 1213 rolls back the whole victim transaction, including occupied slots.
            if (ex.getMostSpecificCause() instanceof SQLException sql
                    && sql.getErrorCode() == 1213) {
                outcome = "deadlock";
                retryRolledBack(entries, canRetry);
            } else {
                failUnresolved(entries, new BusinessException(ErrorCode.RESULT_UNKNOWN));
            }
        } catch (BusinessException ex) {
            failUnresolved(entries, ex);
        } catch (RuntimeException ex) {
            log.warn("Inbox admission transaction failed: {}", ex.getClass().getSimpleName());
            failUnresolved(entries, new BusinessException(ErrorCode.RESULT_UNKNOWN));
        } finally {
            if (timing != null) {
                var waits = new java.util.StringJoiner(",");
                var claims = new java.util.StringJoiner(",");
                for (var entry : entries) {
                    waits.add(Long.toString(start - entry.queuedAt));
                    claims.add(entry.key.claimId.toString());
                }
                timing.write(
                        entries.getFirst().key.campaignId,
                        canRetry ? 1 : 2,
                        outcome,
                        entries.size(),
                        waits.toString(),
                        claims.toString(),
                        take);
            }
        }
    }

    private void retryRolledBack(List<Pending> entries, boolean canRetry) {
        var remaining = recover(entries);
        if (remaining.isEmpty()) return;
        if (canRetry) persist(remaining, false, null);
        else
            for (var entry : remaining)
                complete(entry, new BusinessException(ErrorCode.RESULT_UNKNOWN));
    }

    private void resolveSellout(List<Pending> entries) {
        long campaign = entries.getFirst().key.campaignId;
        // 首次 existing 查询可能早于其他实例的最后一次提交。封存后必须重新核对整批。
        var snapshot = sellouts == null ? null : sellouts.load(campaign);
        var exact = snapshot != null && snapshot.complete();
        Set<UUID> accepted = exact ? Set.of() : existing(entries);
        for (var entry : entries) {
            if (exact
                    ? snapshot.accepted(entry.key.userId)
                    : accepted.contains(entry.key.claimId)) {
                soldOutReplays.increment();
                complete(entry, null);
            } else {
                soldOutRejections.increment();
                complete(entry, new BusinessException(ErrorCode.OUT_OF_STOCK));
            }
        }
    }

    private Stored accept(List<Pending> entries, InboxBatchTiming timing) {
        long campaignId = entries.getFirst().key.campaignId;
        CampaignRow campaign = null;
        Set<UUID> accepted;
        if (integrated) {
            var users = entries.stream().map(entry -> entry.key.userId).toList();
            combinedLookups.increment();
            var lookup =
                    campaigns
                            .shareForInbox(campaignId, users)
                            .orElseThrow(() -> new BusinessException(ErrorCode.NOT_FOUND));
            campaign = lookup.campaign();
            if (lookup.receiptExists()) {
                accepted = existing(entries);
            } else {
                freshBatches.increment();
                accepted = new HashSet<>();
            }
        } else {
            accepted = existing(entries);
        }
        if (timing != null) timing.checkedExisting();
        var missing =
                accepted.isEmpty()
                        ? entries
                        : entries.stream()
                                .filter(entry -> !accepted.contains(entry.key.claimId))
                                .toList();
        // 全批回放无须重新验证活动状态。并发新增仍由唯一键和回滚后的原号回查处理。
        if (missing.isEmpty()) return new Stored(accepted, 0);
        if (campaign == null) {
            campaign =
                    campaigns
                            .shareById(campaignId)
                            .orElseThrow(() -> new BusinessException(ErrorCode.NOT_FOUND));
        }
        checkCampaign(campaign);
        if (timing != null) timing.checkedCampaign();
        List<Integer> slots = inbox.lockFreeSlots(campaignId, missing.size());
        if (timing != null) timing.lockedSlots();
        if (slots.isEmpty()) return new Stored(accepted, 0, inbox.soldOut(campaignId));
        var rows = new ArrayList<Admission>(slots.size());
        for (int i = 0; i < slots.size(); i++) {
            var key = missing.get(i).key;
            rows.add(new Admission(key.userId, key.claimId.toString(), slots.get(i)));
            accepted.add(key.claimId);
        }
        rows.sort(Comparator.comparingLong(Admission::userId));
        if (timing != null) timing.beforeOccupy();
        int occupied;
        try {
            occupied = inbox.occupySlots(campaignId, slots);
        } finally {
            if (timing != null) timing.occupied();
        }
        int inserted = 0;
        if (occupied == slots.size()) {
            try {
                inserted = inbox.insert(campaignId, rows);
            } finally {
                // A deadlock can end the statement before it returns a row count. Exclude rollback
                // time.
                if (timing != null) timing.inserted();
            }
        }
        if (inserted != slots.size()) {
            throw new IllegalStateException(
                    "Inbox admission did not write every reserved slot and row");
        }
        return new Stored(accepted, slots.size());
    }

    private void checkCampaign(CampaignRow campaign) {
        if (campaign.getClaimDispatch() != ClaimDispatch.SQL_INBOX
                || campaign.getStatus() == CampaignStatus.DRAFT) {
            throw new BusinessException(ErrorCode.INVALID_CAMPAIGN_STATE);
        }
        CampaignPhase phase = policy.phase(campaign, clock.instant());
        if (phase != CampaignPhase.CLAIMABLE) {
            throw new BusinessException(
                    switch (phase) {
                        case NOT_STARTED -> ErrorCode.CAMPAIGN_NOT_STARTED;
                        case DISABLED -> ErrorCode.CAMPAIGN_DISABLED;
                        default -> ErrorCode.CAMPAIGN_ENDED;
                    });
        }
    }

    private Set<UUID> existing(List<Pending> entries) {
        var expected = new HashMap<Long, UUID>();
        for (var entry : entries) expected.put(entry.key.userId, entry.key.claimId);
        long campaignId = entries.getFirst().key.campaignId;
        var accepted = new HashSet<UUID>();
        for (var row : inbox.existing(campaignId, List.copyOf(expected.keySet()))) {
            UUID id = expected.get(row.userId());
            if (id != null && id.toString().equals(row.claimId())) accepted.add(id);
        }
        return accepted;
    }

    private List<Pending> recover(List<Pending> entries) {
        if (entries.isEmpty()) return entries;
        try {
            return finishAccepted(entries, existing(entries), null, false);
        } catch (RuntimeException ex) {
            log.warn(
                    "Inbox admission commit could not be verified: {}",
                    ex.getClass().getSimpleName());
            return entries;
        }
    }

    private List<Pending> finishAccepted(
            List<Pending> entries, Set<UUID> accepted, InboxBatchTiming timing, boolean retried) {
        var remaining = new ArrayList<Pending>();
        for (var entry : entries) {
            if (accepted.contains(entry.key.claimId)) {
                if (timing != null && entry.signal != null) {
                    entry.signal.signaling(
                            timing.totalNanos(),
                            retried,
                            timing.commitReturnedAt(),
                            System.nanoTime());
                }
                complete(entry, null);
            } else remaining.add(entry);
        }
        return remaining;
    }

    private void failUnresolved(List<Pending> entries, RuntimeException failure) {
        for (var entry : recover(entries)) complete(entry, failure);
    }

    private void complete(Pending entry, RuntimeException failure) {
        if (failure == null) entry.outcome.complete(entry.key.claimId);
        else entry.outcome.completeExceptionally(failure);
        pending.remove(entry.key, entry);
    }

    @PreDestroy
    void stop() {
        stopping = true;
        lookup.close();
        if (writers == null) return;
        writers.shutdown();
        try {
            if (!writers.awaitTermination(waitMillis, TimeUnit.MILLISECONDS)) writers.shutdownNow();
        } catch (InterruptedException ex) {
            writers.shutdownNow();
            Thread.currentThread().interrupt();
        } finally {
            for (var entry : pending.values())
                complete(entry, new BusinessException(ErrorCode.RESULT_UNKNOWN));
            queue.clear();
        }
    }
}

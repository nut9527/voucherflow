package com.example.voucherflow.queue;

import com.example.voucherflow.campaign.CampaignPolicy;
import com.example.voucherflow.campaign.mapper.CampaignMapper;
import com.example.voucherflow.campaign.model.CampaignPhase;
import com.example.voucherflow.campaign.model.CampaignStatus;
import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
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
import org.springframework.dao.DataAccessException;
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

    private record Pending(Key key, long queuedAt, CompletableFuture<UUID> outcome) {
        Pending(Key key) {
            this(key, System.nanoTime(), new CompletableFuture<>());
        }
    }

    private record Stored(Set<UUID> accepted, int inserted) {}

    private static final Logger log = LoggerFactory.getLogger(ClaimInboxAdmission.class);
    private static final int WRITER_THREADS = 4;
    private final ClaimInboxAdmissionMapper inbox;
    private final CampaignMapper campaigns;
    private final CampaignPolicy policy;
    private final TransactionTemplate tx;
    private final Clock clock;
    private final int batchSize;
    private final long batchWindowNanos;
    private final long waitMillis;
    private final ArrayBlockingQueue<Pending> queue = new ArrayBlockingQueue<>(256);
    private final Object collector = new Object();
    private final ConcurrentHashMap<Key, Pending> pending = new ConcurrentHashMap<>();
    private final ExecutorService writers;
    private final DistributionSummary batchRows;
    private final Timer queueTime;
    private final Timer commitTime;
    private final Counter admitted;
    private volatile boolean stopping;

    @Autowired
    public ClaimInboxAdmission(ClaimInboxAdmissionMapper inbox, CampaignMapper campaigns, CampaignPolicy policy,
            PlatformTransactionManager transactions, ClaimQueueProperties config, Clock clock, MeterRegistry metrics,
            @Value("${voucherflow.messaging.inbox-producer-enabled:false}") boolean enabled,
            @Value("${voucherflow.messaging.inbox-admission-batch-size:16}") int batchSize,
            @Value("${voucherflow.messaging.inbox-admission-batch-window-ms:5}") int batchWindowMillis) {
        this(inbox, campaigns, policy, admissionTransaction(transactions), config, clock, metrics, enabled,
                batchSize, batchWindowMillis);
    }

    ClaimInboxAdmission(ClaimInboxAdmissionMapper inbox, CampaignMapper campaigns, CampaignPolicy policy,
            TransactionTemplate tx, ClaimQueueProperties config, Clock clock, MeterRegistry metrics,
            boolean enabled, int batchSize, int batchWindowMillis) {
        if (batchSize < 1 || batchSize > 16 || batchWindowMillis < 0 || batchWindowMillis > 5) {
            throw new IllegalArgumentException("Inbox admission batch must be 1–16 entries and 0–5 ms");
        }
        if (enabled && config.ticketSecret().getBytes(StandardCharsets.UTF_8).length < 32) {
            throw new IllegalArgumentException("VF_CLAIM_TICKET_SECRET requires at least 32 bytes for inbox admission");
        }
        this.inbox = inbox;
        this.campaigns = campaigns;
        this.policy = policy;
        this.tx = tx;
        this.clock = clock;
        this.batchSize = batchSize;
        batchWindowNanos = TimeUnit.MILLISECONDS.toNanos(batchWindowMillis);
        waitMillis = Math.max(1, config.requestTimeout().toMillis());
        batchRows = metrics.summary("vf.claim.inbox.admission.batch.rows");
        queueTime = metrics.timer("vf.claim.inbox.admission.queue.time");
        commitTime = metrics.timer("vf.claim.inbox.admission.commit.time");
        admitted = metrics.counter("vf.claim.inbox.admission.committed");
        metrics.gauge("vf.claim.inbox.admission.queue.depth", queue, ArrayBlockingQueue::size);
        writers = enabled ? Executors.newFixedThreadPool(WRITER_THREADS,
                Thread.ofPlatform().daemon().name("vf-inbox-admission-writer-", 0).factory()) : null;
        if (writers != null) {
            for (int i = 0; i < WRITER_THREADS; i++) writers.execute(this::writeBatches);
        }
    }

    private static TransactionTemplate admissionTransaction(PlatformTransactionManager transactions) {
        var tx = new TransactionTemplate(transactions);
        tx.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        return tx;
    }

    public UUID submit(long campaignId, long userId) {
        var key = Key.of(campaignId, userId);
        if (writers == null || stopping) return checkedReceipt(key, ErrorCode.SYSTEM_BUSY);
        var candidate = new Pending(key);
        var entry = pending.putIfAbsent(key, candidate);
        if (entry == null) {
            entry = candidate;
            if (!queue.offer(entry) || (stopping && queue.remove(entry))) {
                complete(entry, AdmissionException.throttled(1_000));
                if (previouslyAccepted(campaignId, userId)) return key.claimId;
            }
        }
        try {
            return entry.outcome.get(waitMillis, TimeUnit.MILLISECONDS);
        } catch (TimeoutException ex) {
            return checkedReceipt(key, ErrorCode.RESULT_UNKNOWN);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new BusinessException(ErrorCode.RESULT_UNKNOWN);
        } catch (ExecutionException ex) {
            if (ex.getCause() instanceof RuntimeException failure) throw failure;
            throw new BusinessException(ErrorCode.SYSTEM_BUSY);
        }
    }

    public boolean previouslyAccepted(long campaignId, long userId) {
        var key = Key.of(campaignId, userId);
        try {
            return inbox.previouslyAccepted(campaignId, userId, key.claimId.toString());
        } catch (DataAccessException ex) {
            throw new BusinessException(ErrorCode.SYSTEM_BUSY);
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
                var batch = takeBatch();
                if (batch.isEmpty()) return;
                var campaigns = new LinkedHashMap<Long, List<Pending>>();
                for (var entry : batch) {
                    campaigns.computeIfAbsent(entry.key.campaignId, ignored -> new ArrayList<>()).add(entry);
                }
                campaigns.values().forEach(entries -> persist(entries, true));
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }

    private List<Pending> takeBatch() throws InterruptedException {
        synchronized (collector) {
            var first = queue.poll();
            // Let a closing service drain queued work while inactive writers exit within one idle poll.
            while (first == null && !stopping) first = queue.poll(50, TimeUnit.MILLISECONDS);
            if (first == null) return List.of();
            var batch = new ArrayList<Pending>(batchSize);
            batch.add(first);
            queue.drainTo(batch, batchSize - batch.size());
            long until = first.queuedAt + batchWindowNanos;
            while (!stopping && batch.size() < batchSize) {
                long remaining = until - System.nanoTime();
                if (remaining <= 0) break;
                var next = queue.poll(remaining, TimeUnit.NANOSECONDS);
                if (next == null) break;
                batch.add(next);
                queue.drainTo(batch, batchSize - batch.size());
            }
            return batch;
        }
    }

    private void persist(List<Pending> entries, boolean canRetry) {
        long start = System.nanoTime();
        for (var entry : entries) queueTime.record(start - entry.queuedAt, TimeUnit.NANOSECONDS);
        batchRows.record(entries.size());
        try {
            Stored result = commitTime.record(() -> tx.execute(status -> accept(entries)));
            if (result == null) throw new IllegalStateException("Inbox admission transaction returned no outcome");
            admitted.increment(result.inserted);
            var unaccepted = finishAccepted(entries, result.accepted);
            failUnresolved(unaccepted, AdmissionException.throttled(1_000));
        } catch (DuplicateKeyException ex) {
            retryRolledBack(entries, canRetry);
        } catch (PessimisticLockingFailureException ex) {
            // MySQL 1213 rolls back the whole victim transaction, including occupied slots.
            if (ex.getMostSpecificCause() instanceof SQLException sql && sql.getErrorCode() == 1213) {
                retryRolledBack(entries, canRetry);
            } else {
                failUnresolved(entries, new BusinessException(ErrorCode.RESULT_UNKNOWN));
            }
        } catch (BusinessException ex) {
            failUnresolved(entries, ex);
        } catch (RuntimeException ex) {
            log.warn("Inbox admission transaction failed: {}", ex.getClass().getSimpleName());
            failUnresolved(entries, new BusinessException(ErrorCode.RESULT_UNKNOWN));
        }
    }

    private void retryRolledBack(List<Pending> entries, boolean canRetry) {
        var remaining = recover(entries);
        if (remaining.isEmpty()) return;
        if (canRetry) persist(remaining, false);
        else for (var entry : remaining) complete(entry, new BusinessException(ErrorCode.RESULT_UNKNOWN));
    }

    private Stored accept(List<Pending> entries) {
        long campaignId = entries.getFirst().key.campaignId;
        Set<UUID> accepted = existing(entries);
        var missing = entries.stream().filter(entry -> !accepted.contains(entry.key.claimId)).toList();
        if (missing.isEmpty()) return new Stored(accepted, 0);
        checkCampaign(campaignId);
        List<Integer> slots = inbox.lockFreeSlots(campaignId, missing.size());
        if (slots.isEmpty()) return new Stored(accepted, 0);
        var rows = new ArrayList<Admission>(slots.size());
        for (int i = 0; i < slots.size(); i++) {
            var key = missing.get(i).key;
            rows.add(new Admission(key.userId, key.claimId.toString(), slots.get(i)));
            accepted.add(key.claimId);
        }
        rows.sort(Comparator.comparingLong(Admission::userId));
        if (inbox.occupySlots(campaignId, slots) != slots.size() || inbox.insert(campaignId, rows) != slots.size()) {
            throw new IllegalStateException("Inbox admission did not write every reserved slot and row");
        }
        return new Stored(accepted, slots.size());
    }

    private void checkCampaign(long campaignId) {
        var campaign = campaigns.shareById(campaignId).orElseThrow(() -> new BusinessException(ErrorCode.NOT_FOUND));
        if (campaign.getClaimDispatch() != ClaimDispatch.SQL_INBOX || campaign.getStatus() == CampaignStatus.DRAFT) {
            throw new BusinessException(ErrorCode.INVALID_CAMPAIGN_STATE);
        }
        CampaignPhase phase = policy.phase(campaign, clock.instant());
        if (phase != CampaignPhase.CLAIMABLE) {
            throw new BusinessException(switch (phase) {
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
            return finishAccepted(entries, existing(entries));
        } catch (RuntimeException ex) {
            log.warn("Inbox admission commit could not be verified: {}", ex.getClass().getSimpleName());
            return entries;
        }
    }

    private List<Pending> finishAccepted(List<Pending> entries, Set<UUID> accepted) {
        var remaining = new ArrayList<Pending>();
        for (var entry : entries) {
            if (accepted.contains(entry.key.claimId)) complete(entry, null);
            else remaining.add(entry);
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
        if (writers == null) return;
        writers.shutdown();
        try {
            if (!writers.awaitTermination(waitMillis, TimeUnit.MILLISECONDS)) writers.shutdownNow();
        } catch (InterruptedException ex) {
            writers.shutdownNow();
            Thread.currentThread().interrupt();
        } finally {
            for (var entry : pending.values()) complete(entry, new BusinessException(ErrorCode.RESULT_UNKNOWN));
            queue.clear();
        }
    }
}

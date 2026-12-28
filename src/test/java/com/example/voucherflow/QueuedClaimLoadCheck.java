package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.encoder.PatternLayoutEncoder;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.FileAppender;
import com.example.voucherflow.campaign.mapper.CampaignMapper;
import com.example.voucherflow.fulfillment.FulfillmentProperties;
import com.example.voucherflow.fulfillment.supplier.SupplierProtocol;
import com.example.voucherflow.identity.LoginPrincipal;
import com.example.voucherflow.identity.model.Role;
import com.example.voucherflow.infrastructure.RocketMqRuntime;
import com.example.voucherflow.issuance.ClaimService;
import com.example.voucherflow.protection.RateLimitProperties;
import com.example.voucherflow.queue.ClaimCommand;
import com.example.voucherflow.queue.ClaimFeedbackProperties;
import com.example.voucherflow.queue.ClaimQueueProperties;
import com.example.voucherflow.reconciliation.LocalReconciliationService;
import com.example.voucherflow.support.IsolatedRocketMq;
import com.example.voucherflow.support.MySqlIntegrationTest;
import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import com.sun.net.httpserver.HttpServer;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.cumulative.CumulativeTimer;
import io.micrometer.core.instrument.distribution.DistributionStatisticConfig;
import io.micrometer.core.instrument.distribution.pause.PauseDetector;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.web.context.HttpSessionSecurityContextRepository;
import org.springframework.session.Session;
import org.springframework.session.SessionRepository;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.output.OutputFrame;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.MountableFile;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Testcontainers
@Import({QueuedClaimLoadCheck.StageRegistry.class, ApiLeaseProbe.class})
class QueuedClaimLoadCheck extends MySqlIntegrationTest {
    static final boolean DOCKER_PEERS = Boolean.getBoolean("vf.load.dockerPeers");
    static final String DEPLOYMENT_IMAGE = System.getProperty("vf.load.deploymentImage", "");
    static final boolean DEPLOYED = !DEPLOYMENT_IMAGE.isEmpty();
    static final boolean VERIFY_ACCEPTANCE = Boolean.getBoolean("vf.load.verifyAcceptance");
    static final boolean LEGACY_CHECK = Boolean.getBoolean("vf.load.legacyCheck");
    static final boolean WORKER_CAPACITY = Boolean.getBoolean("vf.load.workerCapacity");

    @Container
    static final GenericContainer<?> REDIS =
            new GenericContainer<>("redis:7.4.2-alpine")
                    .withExposedPorts(6379)
                    .withCommand(
                            "redis-server",
                            "--appendonly",
                            DEPLOYED ? "yes" : "no",
                            "--latency-monitor-threshold",
                            DEPLOYED ? "25" : "0");

    static final IsolatedRocketMq MQ = new IsolatedRocketMq(DOCKER_PEERS);
    static final String WORKER_JAR = System.getProperty("vf.load.workerJar");
    static final int WORKER_RATE = Integer.getInteger("vf.load.workerRate", 80);
    static final int WORKER_COUNT = Integer.getInteger("vf.load.workers", 1);
    static final int WORKER_POOL_SIZE = Integer.getInteger("vf.load.workerPoolSize", 6);
    static final int HOT_API_POOL_SIZE = Integer.getInteger("vf.load.hotApiPoolSize", 0);
    static final int RESULT_API_CONNECTIONS = Integer.getInteger("vf.load.resultApiConnections", 0);
    private static final boolean WORKER_TIER_1 = Boolean.getBoolean("vf.load.workerTier1");
    private static final boolean API_TIER_1 = Boolean.getBoolean("vf.load.apiTier1");
    static final int HOT_API_PROCESSORS = Integer.getInteger("vf.load.hotApiProcessors", 0);
    static final boolean HOT_API_TIER_1 = Boolean.getBoolean("vf.load.hotApiTier1");
    static final boolean SEPARATE_STORE_API = Boolean.getBoolean("vf.load.separateStoreApi");
    static final boolean DOCKER_STORE_API = Boolean.getBoolean("vf.load.dockerStoreApi");
    static final int API_CONNECTIONS =
            Integer.getInteger("spring.datasource.hikari.maximum-pool-size", 16);
    static final int DIRECT_WAIT_MS =
            Integer.getInteger("voucherflow.write-isolation.direct-wait-ms", 0);
    static final int DIRECT_BURST_WAIT_MS =
            Integer.getInteger("voucherflow.write-isolation.direct-burst-wait-ms", 0);
    static final int WORKER_BATCH_SIZE = Integer.getInteger("vf.load.workerBatchSize", 1);
    static final boolean BUCKET_GROUPS = Boolean.getBoolean("vf.load.bucketGroups");
    static final boolean SINGLE_LEDGER = Boolean.getBoolean("vf.load.singleLedger");
    static final boolean UNIT_POOL = Boolean.getBoolean("vf.load.unitPool");
    static final boolean SQL_INBOX = Boolean.getBoolean("vf.load.sqlInbox");
    static final boolean INTEGRATED = Boolean.getBoolean("vf.load.integratedClaimFlow");
    static final boolean ISSUE_STAGES = Boolean.getBoolean("vf.load.issueStages");
    static final boolean ISSUE_VALUES = Boolean.getBoolean("vf.load.issueValues");
    static final boolean VERIFY_FLOW = SQL_INBOX && SEPARATE_STORE_API && WORKER_JAR != null;
    static final boolean EARLY_TOUCH =
            SQL_INBOX
                    && HOT_API_POOL_SIZE > 0
                    && !Boolean.getBoolean("vf.load.saveSessionOnResponse");
    static final boolean ISOLATED_SESSION_REDIS =
            Boolean.getBoolean("vf.load.hotApiIsolatedSessionRedis");
    static final boolean INBOX_BATCH_LOOKUP = Boolean.getBoolean("vf.load.inboxBatchLookup");
    static final int INBOX_ADMISSION_BATCH_SIZE =
            Integer.getInteger("voucherflow.messaging.inbox-admission-batch-size", 16);
    static final int INBOX_ADMISSION_BATCH_WINDOW_MS =
            Integer.getInteger("voucherflow.messaging.inbox-admission-batch-window-ms", 5);
    static final int INBOX_WAKEUP_MS =
            Integer.getInteger("voucherflow.messaging.inbox-wakeup-coalesce-ms", 24);
    static final int INBOX_WAKEUP_ROWS =
            Integer.getInteger("voucherflow.messaging.inbox-wakeup-rows", 0);
    static final boolean WAIT_FOR_RESULT = Boolean.getBoolean("vf.load.waitForResult");
    static final boolean INCLUDE_VOUCHER = Boolean.getBoolean("vf.load.includeVoucher");
    static final boolean WARMUP_RESULTS = Boolean.getBoolean("vf.load.warmupResults");
    static final boolean WARMUP_OVERLAP = Boolean.getBoolean("vf.load.warmupOverlap");
    static final boolean LIVE_POLL =
            WAIT_FOR_RESULT
                    || INCLUDE_VOUCHER
                    || WARMUP_RESULTS
                    || Boolean.getBoolean("vf.load.poll");
    static final boolean WORKER_DIAGNOSTICS = Boolean.getBoolean("vf.load.workerDiagnostics");
    static final boolean INGRESS_DIAGNOSTICS =
            WORKER_DIAGNOSTICS || Boolean.getBoolean("vf.load.ingressDiagnostics");

    enum IngressOutput {
        QUIET,
        SYNC,
        BATCH
    }

    static final IngressOutput INGRESS_OUTPUT =
            INGRESS_DIAGNOSTICS
                    ? IngressOutput.valueOf(System.getProperty("vf.load.ingressOutput", "SYNC"))
                    : IngressOutput.QUIET;
    static final boolean TRACE_INGRESS = INGRESS_OUTPUT != IngressOutput.QUIET;
    static final boolean COMPARE_CLOCKS = INGRESS_DIAGNOSTICS && SQL_INBOX && DOCKER_PEERS;
    static final boolean LOCK_SAMPLES = Boolean.getBoolean("vf.load.lockSamples");
    static final boolean SESSION_SAMPLES = Boolean.getBoolean("vf.load.sessionSamples");
    static final boolean STORE_PROBE = Boolean.getBoolean("vf.load.storeProbe");
    static final boolean MYSQL_LOG_SAMPLES = Boolean.getBoolean("vf.load.mysqlLogSamples");
    static final boolean STORE_LOCK_CONTROL = Boolean.getBoolean("vf.load.storeLockControl");
    static final boolean CONNECTION_ATTRIBUTION =
            Boolean.getBoolean("vf.load.connectionAttribution");
    private static final int PEER_HTTP_PORT = 8080;
    private static final String PEER_JAR = "/tmp/voucherflow.jar";
    private static final String PEER_PROBE = "/tmp/voucherflow-worker-probe.jar";
    static final String COMMIT_LOGGER = "vf.load.claimCommit";
    static final String INGRESS_LOGGER = "vf.load.claimIngress";
    static final String BATCH_LOGGER = "vf.load.inboxBatch";
    static final String DELIVERY_LOGGER = "vf.load.claimDelivery";
    static final String TICKET_KEY = "bench-only-ticket-key-32-bytes-or-longer";
    static final List<String> QUEUE_STAGES =
            List.of("admission", "reserve", "broker.ack", "confirm");
    static final List<String> THROTTLE_REASONS =
            List.of(
                    "global-full",
                    "campaign-share",
                    "campaign-age",
                    "feedback-global",
                    "feedback-share");

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry p) {
        if (UNIT_POOL) MQ.startWithTopics(RocketMqRuntime.TOPIC, RocketMqRuntime.UNIT_POOL_TOPIC);
        else MQ.start();
        p.add("voucherflow.messaging.endpoints", MQ::endpoint);
        p.add("voucherflow.messaging.enabled", () -> true);
        p.add("voucherflow.messaging.integrated-claim-flow", () -> INTEGRATED);
        p.add("voucherflow.messaging.issue-values", () -> ISSUE_VALUES);
        p.add("voucherflow.messaging.consumer-enabled", () -> !SQL_INBOX && WORKER_JAR == null);
        p.add("voucherflow.messaging.inbox-worker-enabled", () -> SQL_INBOX && WORKER_JAR == null);
        p.add(
                "voucherflow.messaging.inbox-producer-enabled",
                () -> SQL_INBOX && HOT_API_POOL_SIZE == 0);
        if (HOT_API_POOL_SIZE > 0 || SQL_INBOX)
            p.add("voucherflow.messaging.producer-enabled", () -> false);
        if (UNIT_POOL) {
            p.add("voucherflow.messaging.unit-pool-route-enabled", () -> !SQL_INBOX);
            p.add("voucherflow.messaging.inbox-route-enabled", () -> SQL_INBOX);
            p.add("voucherflow.messaging.unit-pool-producer-enabled", () -> true);
            p.add("voucherflow.inventory.unit-pool-publication-enabled", () -> true);
            if (WORKER_JAR == null) p.add("voucherflow.messaging.worker-engine", () -> "UNIT_POOL");
            p.add(
                    "voucherflow.inventory.local-buckets",
                    () -> Integer.getInteger("vf.load.buckets", 8));
        }
        p.add("voucherflow.messaging.worker-rate", () -> WORKER_RATE);
        p.add("voucherflow.messaging.worker-batch-size", () -> WORKER_BATCH_SIZE);
        if ("enforce".equalsIgnoreCase(System.getProperty("voucherflow.messaging.feedback.mode"))) {
            // All fixture campaigns are created in this run's new database.
            p.add(
                    "voucherflow.messaging.feedback.campaigns",
                    () ->
                            java.util.stream.IntStream.rangeClosed(1, 256)
                                    .mapToObj(Integer::toString)
                                    .collect(java.util.stream.Collectors.joining(",")));
        }
        p.add("voucherflow.messaging.worker-bucket-groups", () -> BUCKET_GROUPS);
        p.add("voucherflow.session-store", QueuedClaimLoadCheck::sessionStore);
        p.add("voucherflow.messaging.ticket-secret", () -> TICKET_KEY);
        p.add(
                "voucherflow.messaging.result-wait-enabled",
                () -> WAIT_FOR_RESULT && !SEPARATE_STORE_API);
        if (RESULT_API_CONNECTIONS > 0)
            p.add("voucherflow.messaging.result-wait-subscribe-enabled", () -> false);
        p.add("spring.data.redis.host", REDIS::getHost);
        p.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
        p.add("voucherflow.rate-limit.enabled", () -> true);
        p.add(
                "voucherflow.rate-limit.queued-rate",
                () -> Integer.getInteger("vf.load.queuedRate", 1000));
        p.add(
                "voucherflow.rate-limit.queued-burst",
                () -> Integer.getInteger("vf.load.queuedBurst", 1000));
        p.add("voucherflow.cache.enabled", () -> true);
        p.add("voucherflow.fulfillment.enabled", () -> true);
        p.add("voucherflow.fulfillment.api-token", () -> "bench-only-supplier-token-32-bytes");
        p.add("voucherflow.fulfillment.callback-secret", () -> "bench-only-callback-key-32-bytes");
        if (SEPARATE_STORE_API) {
            p.add("spring.datasource.hikari.maximum-pool-size", () -> 1);
            p.add("voucherflow.write-isolation.enabled", () -> false);
            p.add("voucherflow.fulfillment.worker-enabled", () -> false);
        }
    }

    private static String sessionStore() {
        return System.getProperty("vf.load.sessionStore", WORKER_JAR == null ? "jdbc" : "redis");
    }

    @AfterAll
    static void closeBroker(@Autowired RocketMqRuntime runtime) throws Exception {
        runtime.close();
        MQ.close();
    }

    @Autowired SessionRepository<?> sessions;
    @Autowired org.testcontainers.mysql.MySQLContainer database;
    private boolean mysqlCurrentWaits;
    @Autowired ObjectMapper json;
    @Autowired io.micrometer.core.instrument.MeterRegistry metrics;
    @Autowired StageRegistry stageRegistry;
    @Autowired StringRedisTemplate redis;
    @Autowired CampaignMapper campaigns;
    @Autowired ClaimService claims;
    @Autowired TransactionTemplate tx;
    @Autowired com.example.voucherflow.queue.mapper.ClaimInboxAdmissionMapper admissionMapper;
    @Autowired LocalReconciliationService accounting;
    @Autowired FulfillmentProperties supplier;
    @Autowired ClaimQueueProperties queueProperties;
    @Autowired ClaimFeedbackProperties feedbackProperties;
    @Autowired RateLimitProperties rateLimitProperties;

    @Value("${voucherflow.messaging.worker-receive-batch-size:8}")
    int workerReceiveBatchSize;

    @Value("${voucherflow.messaging.status-cache-enabled:false}")
    boolean statusCacheEnabled;

    @Value("${voucherflow.write-isolation.enabled:false}")
    boolean writeIsolationEnabled;

    @Value("${voucherflow.write-isolation.redeem-connections:2}")
    int reservedRedemptionConnections;

    @Value("${voucherflow.messaging.status-poll-optimization:true}")
    boolean adaptivePollDelay;

    @Value("${voucherflow.messaging.initial-poll-backoff:false}")
    boolean initialPollBackoff;

    @Value("${voucherflow.messaging.status-db-concurrency:4}")
    int statusDbConcurrency;

    @Value("${voucherflow.messaging.result-voucher-batch-size:1}")
    int resultVoucherBatchSize;

    @Value("${voucherflow.inventory.unit-pool-target:96}")
    int unitPoolTarget;

    @Value("${voucherflow.inventory.unit-pool-low-water:48}")
    int unitPoolLowWater;

    @Value("${voucherflow.inventory.unit-pool-refill-ms:250}")
    long unitPoolRefillMs;

    final HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
    // Dedicated connection cache for waits. A pending GET never ties up a reusable POST socket.
    final HttpClient resultHttp =
            INTEGRATED
                    ? HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()
                    : http;
    private volatile ClientTransportDiagnostics activeTransport;
    private static final String ENTRY = System.getProperty("vf.load.routingEntry", "");
    private static final String GATEWAY_PATH = System.getProperty("vf.load.gatewayPath", "");
    private static final String GATEWAY_CLIENT =
            System.getProperty("vf.load.gatewayClient", "java");
    private static final String GATEWAY_ENGINE =
            System.getProperty("vf.load.gatewayEngine", "node");
    private static final int NEW_CLAIMS_PER_SECOND =
            Integer.getInteger("vf.load.newClaimsPerSecond", -1);
    private static final int QUERY_SLOTS = Integer.getInteger("vf.load.querySlots", 96);
    private static final String SQL_POLICY =
            System.getProperty("vf.load.sqlFeedbackPolicy", "legacy");
    private GatewayHttpTransport gatewayClient;
    private static final int ROUTING_CONNECTIONS =
            Integer.getInteger("vf.load.routingClaimConnections", 0);
    private final Semaphore claimConnections =
            ENTRY.isEmpty() || ROUTING_CONNECTIONS == 0
                    ? null
                    : new Semaphore(ROUTING_CONNECTIONS, true);
    private static final String CAPACITY_CASE = System.getProperty("vf.load.sqlCapacityCase", "");
    private static final String SQL_ADMISSION =
            System.getProperty("vf.load.sqlAdmission", "observe");
    private int gatewayPort;
    private volatile RoutingEvidence routing;
    private SessionReadDiagnostics sessionReads;

    record Account(long id, String cookie, String csrf) {}

    record Coupon(long id, String code) {}

    record QueuedFixture(long campaignId, long initialUnits, long initialQuota) {}

    record Event(String type, int index, long offset) {}

    record Response(int status, JsonNode body, long retrySeconds, long receivedNanos) {}

    record Sample(
            Event event,
            long user,
            long plannedMs,
            long startedMs,
            long responseMs,
            int status,
            boolean valid,
            String code,
            String resourceId,
            String claimId,
            String ticket,
            String waitUrl,
            long retrySeconds,
            long sentNanos,
            long receivedNanos) {}

    record Decision(
            long user,
            String claimId,
            String rejection,
            String order,
            String voucher,
            long completedMs,
            long decidedMs,
            boolean usableAndOwned,
            String storeId,
            long expiresMs,
            String redemptionCode) {}

    record StageTiming(int count, Double p95Ms, Double p99Ms) {}

    record HotApiMetrics(
            Map<String, Integer> stageCounts,
            double brokerAckTotalMs,
            long statusOrigins,
            long statusHits,
            Map<String, Long> throttles,
            Map<String, Long> admissionRejections) {}

    record MeterTotal(long count, double total) {
        MeterTotal minus(MeterTotal before) {
            return before == null
                    ? this
                    : new MeterTotal(count - before.count, total - before.total);
        }
    }

    record VoucherResultMetrics(MeterTotal batchRows, MeterTotal originTimeMs) {
        VoucherResultMetrics minus(VoucherResultMetrics before) {
            return new VoucherResultMetrics(
                    batchRows == null ? null : batchRows.minus(before.batchRows),
                    originTimeMs == null ? null : originTimeMs.minus(before.originTimeMs));
        }
    }

    record InboxAdmissionMetrics(
            MeterTotal batchRows,
            MeterTotal queueTimeMs,
            MeterTotal commitTimeMs,
            Map<String, Long> rejectedByReason,
            MeterTotal lookupRows,
            Long lookupOverloaded,
            Long lookupTimeouts,
            Long withdrawn,
            Long earlyWakeups,
            Long combinedLookups,
            Long freshBatches,
            MeterTotal writerBorrowMs,
            MeterTotal writerBorrowFailedMs,
            MeterTotal lookupBorrowMs,
            MeterTotal lookupBorrowFailedMs) {
        InboxAdmissionMetrics minus(InboxAdmissionMetrics before) {
            var reasons = new TreeMap<>(rejectedByReason);
            reasons.replaceAll((reason, count) -> count - before.rejectedByReason.get(reason));
            return new InboxAdmissionMetrics(
                    batchRows == null ? null : batchRows.minus(before.batchRows),
                    queueTimeMs == null ? null : queueTimeMs.minus(before.queueTimeMs),
                    commitTimeMs == null ? null : commitTimeMs.minus(before.commitTimeMs),
                    reasons,
                    delta(lookupRows, before.lookupRows),
                    delta(lookupOverloaded, before.lookupOverloaded),
                    delta(lookupTimeouts, before.lookupTimeouts),
                    delta(withdrawn, before.withdrawn),
                    delta(earlyWakeups, before.earlyWakeups),
                    delta(combinedLookups, before.combinedLookups),
                    delta(freshBatches, before.freshBatches),
                    delta(writerBorrowMs, before.writerBorrowMs),
                    delta(writerBorrowFailedMs, before.writerBorrowFailedMs),
                    delta(lookupBorrowMs, before.lookupBorrowMs),
                    delta(lookupBorrowFailedMs, before.lookupBorrowFailedMs));
        }

        // A missing snapshot or disabled probe must not be reported as zero or include warmup.
        private static MeterTotal delta(MeterTotal after, MeterTotal before) {
            return after == null || before == null ? null : after.minus(before);
        }

        private static Long delta(Long after, Long before) {
            return after == null || before == null ? null : after - before;
        }
    }

    record PendingSample(long sampledMs, long pending, long oldestAgeMs) {}

    record InboxAudit(long rows, long pending, long occupied, long missingDecision) {}

    record Inbox503Outcome(
            int requests, int decided, int noDecision, long withOrder, long withVoucher) {}

    record ClientClock(long originNanos, long originEpochNanos) {
        static ClientClock capture() {
            long before = System.nanoTime();
            long epochNanos = TimeUnit.MILLISECONDS.toNanos(System.currentTimeMillis());
            return new ClientClock(before + (System.nanoTime() - before) / 2, epochNanos);
        }

        long epochNanos(long nanos) {
            return originEpochNanos + (nanos - originNanos);
        }

        long millis(long nanos) {
            return TimeUnit.NANOSECONDS.toMillis(epochNanos(nanos));
        }
    }

    final class RoundCalibration {
        final ClientClock clock;
        final RedisTimeConnection directTime;
        final ContainerClockDiagnostics comparison;
        final ClockDiagnostics redisClock = new ClockDiagnostics();
        final ClockDiagnostics hostClock = new ClockDiagnostics();
        final RedisTimeCoverage coverage = new RedisTimeCoverage();

        RoundCalibration(
                ClientClock clock,
                ContainerClockDiagnostics comparison,
                RedisTimeConnection directTime) {
            this.clock = clock;
            this.comparison = comparison;
            this.directTime = directTime;
        }

        synchronized void anchor() {
            long before = clock.epochNanos(System.nanoTime());
            Long us = null;
            try {
                us = directTime.micros();
            } catch (IOException ignored) {
                // 保留失败读数，不以之后的样本填补缺口。
            }
            coverage.add(before, clock.epochNanos(System.nanoTime()), us);
        }

        synchronized void sample(CommitClockEvidence.Phase phase) {
            long before = clock.epochNanos(System.nanoTime());
            long source = TimeUnit.MILLISECONDS.toMicros(System.currentTimeMillis());
            long after = clock.epochNanos(System.nanoTime());
            hostClock.host(phase, before, after, source);
            before = clock.epochNanos(System.nanoTime());
            try {
                Long redisMicros =
                        directTime != null
                                ? directTime.micros()
                                : redis.execute(
                                        (org.springframework.data.redis.core.RedisCallback<Long>)
                                                connection ->
                                                        connection
                                                                .serverCommands()
                                                                .time(TimeUnit.MICROSECONDS));
                after = clock.epochNanos(System.nanoTime());
                redisClock.redis(phase, before, after, redisMicros, false);
                coverage.add(before, after, redisMicros);
                if (comparison != null) comparison.redis(phase, before, after, redisMicros, null);
            } catch (IOException | org.springframework.dao.DataAccessException ex) {
                after = clock.epochNanos(System.nanoTime());
                redisClock.redis(phase, before, after, null, true);
                coverage.add(before, after, null);
                if (comparison != null) comparison.redis(phase, before, after, null, "ERROR");
            }
        }
    }

    record ThroughputSegment(
            int second,
            int durationSeconds,
            long sent,
            long accepted,
            Long committed,
            Long outstandingAtStart,
            Long outstandingAtEnd,
            long peakSampledPending,
            long maxSampledOldestAgeMs) {
        boolean meetsThroughput(long expectedCommitted) {
            return committed != null
                    && committed >= expectedCommitted
                    && outstandingAtEnd <= outstandingAtStart;
        }
    }

    record Visible(
            long observedNanos, String status, String order, String voucher, String rejection) {
        boolean matches(Decision decision) {
            return decision != null
                    && (decision.voucher != null
                            ? "FULFILLED".equals(status)
                                    && decision.usableAndOwned
                                    && Objects.equals(decision.order, order)
                                    && decision.voucher.equals(voucher)
                            : "REJECTED".equals(status)
                                    && Objects.equals(decision.rejection, rejection));
        }
    }

    record DetailObservation(
            Long observedNanos,
            String outcome,
            String order,
            String voucher,
            String campaignId,
            String store,
            String state,
            String expiresAt,
            String redemptionCode) {
        static DetailObservation read(long observedNanos, String outcome, JsonNode data) {
            return new DetailObservation(
                    observedNanos,
                    outcome,
                    data.path("orderId").asString(null),
                    data.path("id").asString(null),
                    data.path("campaignId").asString(null),
                    data.path("storeId").asString(null),
                    data.path("status").asString(null),
                    data.path("expiresAt").asString(""),
                    data.path("redemptionCode").asString(null));
        }

        String verify(Decision decision, long campaign, long observedMs) {
            if (!"DETAIL_RECEIVED".equals(outcome)) return outcome;
            if (decision == null
                    || !decision.usableAndOwned
                    || !Objects.equals(order, decision.order)
                    || !Objects.equals(voucher, decision.voucher)
                    || !Long.toString(campaign).equals(campaignId)
                    || !Objects.equals(store, decision.storeId)
                    || !"UNUSED".equals(state)
                    || redemptionCode == null
                    || redemptionCode.isBlank()
                    || !redemptionCode.equals(decision.redemptionCode)) return "DETAIL_MISMATCH";
            try {
                long expiry = Instant.parse(expiresAt).toEpochMilli();
                return expiry == decision.expiresMs && expiry > observedMs
                        ? "DETAIL_VERIFIED"
                        : "DETAIL_MISMATCH";
            } catch (java.time.format.DateTimeParseException ex) {
                return "DETAIL_MISMATCH";
            }
        }
    }

    /** 每次受理后独立等待结果并读取本人券详情，领取的在途名额不被占用。 */
    final class LivePolls implements AutoCloseable {
        final java.util.concurrent.ExecutorService clients =
                Executors.newVirtualThreadPerTaskExecutor();
        final Map<Long, Visible> terminal = new ConcurrentHashMap<>();
        final Map<Long, DetailObservation> details = new ConcurrentHashMap<>();
        final Map<String, Long> outcomes = new ConcurrentHashMap<>();
        final Map<Long, Long> requestsBySecond = new ConcurrentHashMap<>();
        final Map<Long, Integer> requestsByUser = new ConcurrentHashMap<>();
        final Map<Long, Long> firstSent = new ConcurrentHashMap<>(),
                firstResponse = new ConcurrentHashMap<>();
        final Map<Long, Long> firstQueued = new ConcurrentHashMap<>();
        final Semaphore resultConnections = new Semaphore(QUERY_SLOTS, true);
        final ConcurrentLinkedQueue<Long> durations = new ConcurrentLinkedQueue<>();
        final java.util.concurrent.atomic.LongAdder detailRequests =
                new java.util.concurrent.atomic.LongAdder();
        final long startNanos;
        final long deadlineNanos;
        final ConcurrentLinkedQueue<Long> firstQueries;

        LivePolls(long startNanos, long deadlineNanos) {
            this(startNanos, deadlineNanos, null);
        }

        LivePolls(long startNanos, long deadlineNanos, ConcurrentLinkedQueue<Long> firstQueries) {
            this.startNanos = startNanos;
            this.deadlineNanos = deadlineNanos;
            this.firstQueries = firstQueries;
        }

        void onReceipt(Sample sample) {
            if (LIVE_POLL && sample.valid && sample.event.type.equals("queued"))
                clients.execute(() -> poll(sample));
        }

        void poll(Sample sample) {
            String statusUrl =
                    ("gateway".equals(ENTRY) ? "/hot" : "") + "/api/me/claims/" + sample.claimId;
            boolean wait = WAIT_FOR_RESULT && sample.waitUrl != null && !sample.waitUrl.isBlank();
            if (wait && !Objects.equals(sample.waitUrl, statusUrl + "/wait")) {
                outcomes.merge("WAIT_URL_MISMATCH", 1L, Long::sum);
                return;
            }
            if (wait) statusUrl = sample.waitUrl;
            if (INCLUDE_VOUCHER) statusUrl += "?includeVoucher=true";
            long delaySeconds = wait ? 0 : Math.max(1L, sample.retrySeconds);
            try {
                while (true) {
                    if (deadlineNanos - System.nanoTime() <= TimeUnit.SECONDS.toNanos(delaySeconds))
                        return;
                    if (delaySeconds > 0) TimeUnit.SECONDS.sleep(delaySeconds);
                    long queued = System.nanoTime();
                    if (INTEGRATED
                            && !resultConnections.tryAcquire(
                                    Math.max(0, deadlineNanos - System.nanoTime()),
                                    TimeUnit.NANOSECONDS)) return;
                    long started = System.nanoTime();
                    if (started >= deadlineNanos) {
                        if (INTEGRATED) resultConnections.release();
                        return;
                    }
                    requestsBySecond.merge(
                            TimeUnit.NANOSECONDS.toSeconds(started - startNanos), 1L, Long::sum);
                    int attempt = requestsByUser.merge(sample.user, 1, Integer::sum);
                    if (firstQueries != null && attempt == 1) firstQueries.add(started);
                    if (attempt == 1) {
                        firstQueued.put(sample.user, queued);
                        firstSent.put(sample.user, started);
                    }
                    Response reply;
                    try {
                        reply =
                                call(
                                        resultPort(),
                                        users.get(sample.event.index),
                                        statusUrl,
                                        null,
                                        Map.of("X-Claim-Ticket", sample.ticket));
                    } catch (InterruptedException ex) {
                        throw ex;
                    } catch (Exception ex) {
                        durations.add(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
                        outcomes.merge("ERROR_" + ex.getClass().getSimpleName(), 1L, Long::sum);
                        delaySeconds = 1;
                        continue;
                    } finally {
                        if (INTEGRATED) resultConnections.release();
                    }
                    if (attempt == 1) firstResponse.put(sample.user, reply.receivedNanos);
                    durations.add(TimeUnit.NANOSECONDS.toMillis(reply.receivedNanos - started));
                    var data = reply.body.path("data");
                    boolean matches =
                            reply.status == 200
                                    && reply.body.path("code").asString("").equals("OK")
                                    && data.path("claimId").asString("").equals(sample.claimId);
                    String status =
                            matches
                                    ? data.path("status").asString("INVALID")
                                    : "ERROR_" + reply.status;
                    outcomes.merge(status, 1L, Long::sum);
                    if (status.equals("FULFILLED") || status.equals("REJECTED")) {
                        var observed =
                                new Visible(
                                        reply.receivedNanos,
                                        status,
                                        data.path("orderId").asString(null),
                                        data.path("voucherId").asString(null),
                                        data.path("reason").asString(null));
                        terminal.put(sample.user, observed);
                        if (status.equals("FULFILLED")) {
                            var voucher = data.path("voucher");
                            var detail =
                                    INCLUDE_VOUCHER
                                            ? DetailObservation.read(
                                                    reply.receivedNanos,
                                                    voucher.isObject()
                                                            ? "DETAIL_RECEIVED"
                                                            : "DETAIL_MISSING_FROM_RESULT",
                                                    voucher)
                                            : fetchDetail(sample, observed);
                            details.put(sample.user, detail);
                        }
                        return;
                    }
                    delaySeconds = Math.max(1L, reply.retrySeconds);
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        }

        private DetailObservation fetchDetail(Sample sample, Visible visible)
                throws InterruptedException {
            if (visible.voucher == null || !visible.voucher.matches("[0-9]+"))
                return new DetailObservation(
                        null, "DETAIL_MISMATCH", null, null, null, null, null, null, null);
            try {
                detailRequests.increment();
                var reply =
                        call(
                                resultPort(),
                                users.get(sample.event.index),
                                "/api/me/vouchers/" + visible.voucher,
                                null,
                                Map.of());
                var data = reply.body.path("data");
                String result =
                        reply.status == 200 && "OK".equals(reply.body.path("code").asString(""))
                                ? "DETAIL_RECEIVED"
                                : "DETAIL_HTTP_" + reply.status;
                return DetailObservation.read(reply.receivedNanos, result, data);
            } catch (InterruptedException ex) {
                throw ex;
            } catch (Exception ex) {
                return new DetailObservation(
                        null,
                        "DETAIL_" + ex.getClass().getSimpleName(),
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null);
            }
        }

        @Override
        public void close() {
            clients.close();
        }
    }

    /** 按压测轮次统计 API 四个阶段的耗时，避免上一轮的样本影响本轮分位数。 */
    static class StageRegistry extends SimpleMeterRegistry {
        private final Map<String, ConcurrentLinkedQueue<Long>> stages = new LinkedHashMap<>();

        StageRegistry() {
            for (String stage : QUEUE_STAGES)
                stages.put("vf.claim.queue." + stage + ".time", new ConcurrentLinkedQueue<>());
        }

        @Override
        protected Timer newTimer(
                Meter.Id id, DistributionStatisticConfig config, PauseDetector detector) {
            var samples = stages.get(id.getName());
            if (samples == null) return super.newTimer(id, config, detector);
            return new CumulativeTimer(id, clock, config, detector, getBaseTimeUnit(), false) {
                @Override
                protected void recordNonNegative(long duration, TimeUnit unit) {
                    super.recordNonNegative(duration, unit);
                    samples.add(unit.toNanos(duration));
                }
            };
        }

        void beginRound() {
            stages.values().forEach(ConcurrentLinkedQueue::clear);
        }

        Map<String, StageTiming> timings() {
            Map<String, StageTiming> result = new LinkedHashMap<>();
            stages.forEach(
                    (name, samples) -> {
                        var sorted = samples.stream().sorted().toList();
                        String stage =
                                name.substring(
                                        "vf.claim.queue.".length(),
                                        name.length() - ".time".length());
                        result.put(
                                stage,
                                new StageTiming(
                                        sorted.size(),
                                        quantileMs(sorted, .95),
                                        quantileMs(sorted, .99)));
                    });
            return result;
        }

        private static Double quantileMs(List<Long> sortedNanos, double fraction) {
            if (sortedNanos.isEmpty()) return null;
            return sortedNanos.get((int) Math.ceil(sortedNanos.size() * fraction) - 1)
                    / 1_000_000.0;
        }
    }

    final int burstRate = Integer.getInteger("vf.load.burstRate", 200);
    final int burstSeconds = Integer.getInteger("vf.load.burstSeconds", 10);
    final int mixedSeconds = Integer.getInteger("vf.load.mixedSeconds", 60);
    final int drainSeconds = Integer.getInteger("vf.load.drainSeconds", 40);
    final Map<String, SupplierProtocol.Result> remote = new ConcurrentHashMap<>();
    List<Account> users;
    Account clerk;
    Account admin;
    int hotApiPort;
    int resultApiPort;
    int storeApiPort;
    private int supplierDbPort;
    private final String supplierDbPassword = UUID.randomUUID().toString();

    private boolean storeWriteIsolation() {
        return SEPARATE_STORE_API
                ? Boolean.getBoolean("voucherflow.write-isolation.enabled")
                : writeIsolationEnabled;
    }

    @Test
    void measure() throws Exception {
        if (NEW_CLAIMS_PER_SECOND != -1) {
            assertThat(NEW_CLAIMS_PER_SECOND).isIn(0, 30);
            assertThat(GATEWAY_CLIENT).isEqualTo("node");
            assertThat(burstRate).isEqualTo(600);
        }
        if (QUERY_SLOTS != 96) {
            assertThat(QUERY_SLOTS).isEqualTo(192);
            assertThat(DEPLOYED && "single".equals(ENTRY) && INTEGRATED).isTrue();
        }
        if ("node".equals(GATEWAY_CLIENT))
            assertThat(DEPLOYED && "gateway".equals(ENTRY) && !GATEWAY_PATH.isEmpty())
                    .as("Socket timings require an explicit isolated gateway path")
                    .isTrue();
        var scenarios =
                List.of(System.getProperty("vf.load.scenarios", "burst,soldout,mixed").split(","));
        assertThat(scenarios).allMatch(Set.of("burst", "soldout", "mixed", "overload")::contains);
        int rounds = Integer.getInteger("vf.load.rounds", 3);
        if (STORE_LOCK_CONTROL)
            assertThat(
                            STORE_PROBE
                                    && rounds == 1
                                    && burstSeconds == 10
                                    && mixedSeconds == 60
                                    && scenarios.equals(List.of("mixed")))
                    .as("Isolated lock control only")
                    .isTrue();
        if (SESSION_SAMPLES)
            assertThat(COMPARE_CLOCKS && !LOCK_SAMPLES)
                    .as("Lightweight Docker inbox sampling")
                    .isTrue();
        if (STORE_PROBE)
            assertThat(
                            DEPLOYED
                                    && COMPARE_CLOCKS
                                    && DOCKER_STORE_API
                                    && !LOCK_SAMPLES
                                    && !SESSION_SAMPLES)
                    .as("Store probe requires isolated deployment")
                    .isTrue();
        if (VERIFY_ACCEPTANCE)
            assertThat(
                            DEPLOYED
                                    && SQL_INBOX
                                    && "gateway".equals(ENTRY)
                                    && RESULT_API_CONNECTIONS > 0)
                    .as("Acceptance exercise requires isolated SQL peers")
                    .isTrue();
        if (MYSQL_LOG_SAMPLES)
            assertThat(
                            DEPLOYED
                                    && COMPARE_CLOCKS
                                    && !LOCK_SAMPLES
                                    && !SESSION_SAMPLES
                                    && !STORE_PROBE
                                    && Boolean.getBoolean("vf.load.apiDiagnostics"))
                    .as("Log sampling requires an isolated deployment and the driver sampler")
                    .isTrue();
        if (LOCK_SAMPLES
                || SESSION_SAMPLES
                || STORE_PROBE
                || VERIFY_ACCEPTANCE
                || MYSQL_LOG_SAMPLES) {
            // Grant the benchmark account visibility into locks on this disposable MySQL instance.
            try (var conn =
                            java.sql.DriverManager.getConnection(
                                    database.getJdbcUrl(), "root", database.getPassword());
                    var grant = conn.createStatement()) {
                if (LOCK_SAMPLES || SESSION_SAMPLES || STORE_PROBE || VERIFY_ACCEPTANCE) {
                    grant.execute("GRANT SELECT ON performance_schema.* TO 'vf_test'@'%'");
                    grant.execute("GRANT PROCESS ON *.* TO 'vf_test'@'%'");
                } else {
                    grant.execute(
                            "GRANT SELECT ON performance_schema.file_summary_by_event_name TO 'vf_test'@'%'");
                    grant.execute(
                            "GRANT SELECT ON performance_schema.events_statements_summary_global_by_event_name TO 'vf_test'@'%'");
                }
                // Only the instrumented Docker run's disposable MySQL instance. No history or SQL
                // capture.
                if (COMPARE_CLOCKS && (LOCK_SAMPLES || SESSION_SAMPLES || STORE_PROBE)) {
                    grant.executeUpdate(
                            "UPDATE performance_schema.setup_consumers SET ENABLED='YES' "
                                    + "WHERE NAME='events_waits_current'");
                    try (var rs =
                            grant.executeQuery(
                                    "SELECT ENABLED FROM performance_schema.setup_consumers "
                                            + "WHERE NAME='events_waits_current'")) {
                        mysqlCurrentWaits = rs.next() && "YES".equals(rs.getString(1));
                    }
                }
            }
            // MySQL applies static global privileges at login. Reconnect before fixture creation
            // and preheat.
            jdbc.getDataSource()
                    .unwrap(com.zaxxer.hikari.HikariDataSource.class)
                    .getHikariPoolMXBean()
                    .softEvictConnections();
            if (LOCK_SAMPLES)
                jdbc.queryForObject(
                        "SELECT COUNT(*) FROM information_schema.innodb_trx", Long.class);
        }
        assertThat(WORKER_COUNT).isPositive();
        assertThat(WORKER_POOL_SIZE).isPositive();
        if (SQL_INBOX)
            assertThat(UNIT_POOL).as("SQL inbox uses queued local unit-pool campaigns").isTrue();
        if (INBOX_BATCH_LOOKUP) {
            assertThat(SQL_INBOX).as("Batched receipt lookups require SQL inbox").isTrue();
            assertThat(HOT_API_POOL_SIZE)
                    .as("Batched receipt lookups require an isolated hot API")
                    .isPositive();
        }
        if (WORKER_JAR == null)
            assertThat(WORKER_COUNT).as("Multiple workers require vf.load.workerJar").isOne();
        if (DOCKER_PEERS) {
            assertThat(WORKER_JAR).as("Docker peers require vf.load.workerJar").isNotNull();
            assertThat(HOT_API_POOL_SIZE)
                    .as("Docker peers require a hot API on the same bridge")
                    .isPositive();
        }
        if (WORKER_DIAGNOSTICS)
            assertThat(WORKER_JAR).as("Worker diagnostics require vf.load.workerJar").isNotNull();
        if (CONNECTION_ATTRIBUTION)
            assertThat(WORKER_DIAGNOSTICS)
                    .as("Connection attribution requires vf.load.workerDiagnostics")
                    .isTrue();
        assertThat(HOT_API_POOL_SIZE).as("Hot API connection budget").isNotNegative();
        assertThat(RESULT_API_CONNECTIONS).as("Result API connection budget").isNotNegative();
        if (RESULT_API_CONNECTIONS > 0)
            assertThat(RESULT_API_CONNECTIONS)
                    .as("Result API budget leaves a connection for the hot POST API")
                    .isLessThan(HOT_API_POOL_SIZE);
        if (HOT_API_POOL_SIZE > 0) {
            assertThat(WORKER_JAR).as("An isolated hot API requires vf.load.workerJar").isNotNull();
            assertThat(sessionStore())
                    .as("An isolated hot API shares Redis sessions with the store API")
                    .isEqualTo("redis");
        }
        if (SEPARATE_STORE_API) {
            assertThat(HOT_API_POOL_SIZE)
                    .as("The split store benchmark requires an independent hot API")
                    .isPositive();
            assertThat(CONNECTION_ATTRIBUTION)
                    .as("The fixture JVM cannot attribute store API connection acquisitions")
                    .isFalse();
            int minimumStoreConnections =
                    storeWriteIsolation() ? reservedRedemptionConnections + 1 : 1;
            assertThat(API_CONNECTIONS - 1)
                    .as("Store API connection budget after reserving one fixture connection")
                    .isGreaterThanOrEqualTo(minimumStoreConnections);
        }
        int count =
                Math.max(
                        burstRate * burstSeconds * (scenarios.contains("overload") ? 2 : 1),
                        scenarios.contains("mixed") || scenarios.contains("overload")
                                ? 30 * mixedSeconds
                                : 1);
        users =
                accounts(
                        LEGACY_CHECK
                                ? 2
                                : WORKER_CAPACITY || !CAPACITY_CASE.isEmpty() ? 200 : count);
        clerk = account(clerkId(), "queue-clerk", Role.CLERK, sessions);
        if (UNIT_POOL || HOT_API_POOL_SIZE > 0)
            admin =
                    account(
                            count("SELECT id FROM users WHERE username=?", "admin-demo"),
                            "admin-demo",
                            Role.ADMIN,
                            sessions);
        var environment = benchmarkEnvironment();
        var server = DEPLOYED ? null : startSupplier();
        var reports = new ArrayList<Map<String, Object>>();
        String artifactHash = null;
        if (WORKER_JAR != null) {
            var digest = java.security.MessageDigest.getInstance("SHA-256");
            try (var stream =
                    new java.security.DigestInputStream(
                            Files.newInputStream(Path.of(WORKER_JAR)), digest)) {
                stream.transferTo(java.io.OutputStream.nullOutputStream());
            }
            artifactHash = java.util.HexFormat.of().formatHex(digest.digest());
        }
        Path root = Path.of("").toAbsolutePath().normalize();
        Path report =
                root.resolve(System.getProperty("vf.load.output", "target/queued-claim-load.json"))
                        .normalize();
        if (!report.startsWith(root))
            throw new IllegalArgumentException("Report must be inside the project");
        Files.createDirectories(report.getParent());
        var workerLogs = new ArrayList<Path>();
        var peers = new ArrayList<Peer>();
        Path ingressLog = report.resolveSibling("queued-api-ingress.log");
        Path hotApiLog = report.resolveSibling("queued-hot-api.log");
        Path resultApiLog = report.resolveSibling("queued-result-api.log");
        Path storeApiLog = report.resolveSibling("queued-store-api.log");
        for (int i = 0; i < WORKER_COUNT; i++)
            workerLogs.add(
                    report.resolveSibling(
                            WORKER_JAR == null
                                    ? "queued-embedded-commit.log"
                                    : WORKER_COUNT == 1
                                            ? "queued-worker.log"
                                            : "queued-worker-" + (i + 1) + ".log"));
        boolean inboxProbe = INGRESS_DIAGNOSTICS && SQL_INBOX && HOT_API_POOL_SIZE > 0;
        if (HOT_API_TIER_1)
            assertThat(inboxProbe)
                    .as("Tier 1 requires SQL inbox and the isolated hot API probe")
                    .isTrue();
        boolean warmupComplete = false;
        if (ISOLATED_SESSION_REDIS)
            assertThat(inboxProbe)
                    .as("Session isolation requires SQL inbox and the hot API probe")
                    .isTrue();
        try (var mysqlBridge = DOCKER_PEERS ? MQ.attachPeerService(database, "claim-mysql") : null;
                var redisBridge = DOCKER_PEERS ? MQ.attachPeerService(REDIS, "claim-redis") : null;
                var probe =
                        WORKER_DIAGNOSTICS || inboxProbe
                                ? QueuedWorkerDiagnostics.prepare(report.getParent())
                                : null;
                var deployed =
                        DEPLOYED
                                ? DeployedPeers.start(
                                        deploymentEnvironment(probe),
                                        workerLogs,
                                        hotApiLog,
                                        storeApiLog)
                                : null;
                var client =
                        GATEWAY_PATH.isEmpty()
                                ? null
                                : deployed.openGatewayClient(
                                        GATEWAY_PATH, probe.probeJar(), GATEWAY_CLIENT);
                var commitCapture =
                        WORKER_JAR == null
                                ? captureTrace(COMMIT_LOGGER, workerLogs.getFirst())
                                : null;
                var ingressCapture =
                        INGRESS_DIAGNOSTICS && HOT_API_POOL_SIZE == 0
                                ? captureTrace(INGRESS_LOGGER, ingressLog)
                                : null;
                var batchCapture =
                        INGRESS_DIAGNOSTICS && SQL_INBOX && HOT_API_POOL_SIZE == 0
                                ? captureTrace(
                                        BATCH_LOGGER, report.resolveSibling("queued-inbox.log"))
                                : null) {
            Peer hotApi = null;
            try {
                if (deployed != null) {
                    supplierDbPort = deployed.supplierDbPort();
                    storeApiPort = deployed.storePort();
                    hotApiPort = deployed.hotPort();
                    gatewayPort = deployed.gatewayPort();
                    gatewayClient = client;
                    environment.put("deployment", deployed.evidence());
                    environment.put("sqlAdmissionVerified", deployed.sqlAdmissionVerified());
                } else if (WORKER_JAR != null) {
                    for (Path log : workerLogs)
                        peers.add(startWorker(log, WORKER_DIAGNOSTICS ? probe : null));
                    if (!DOCKER_PEERS) awaitWorkerStartup(peers, workerLogs);
                }
                if (HOT_API_POOL_SIZE > 0) {
                    if (deployed == null) {
                        hotApi = startHotApi(hotApiLog, false, inboxProbe ? probe : null);
                        peers.add(hotApi);
                        hotApiPort =
                                DOCKER_PEERS
                                        ? hotApi.container().getMappedPort(PEER_HTTP_PORT)
                                        : awaitApiPort(hotApi, hotApiLog);
                    }
                    double measuredPool = hotApiMeter("jdbc.connections.max", null, "VALUE");
                    assertThat(measuredPool)
                            .as("Hot POST API connection pool limit")
                            .isEqualTo(HOT_API_POOL_SIZE - RESULT_API_CONNECTIONS);
                    environment.put("hotApiGeneralConnections", (int) measuredPool);
                    if (INTEGRATED) {
                        var wakeup = hotApiMeter("vf.claim.inbox.wakeup.rows", null);
                        assertThat(wakeup.has("measurements"))
                                .as("Hot API inbox wakeup gauge")
                                .isTrue();
                        assertThat(meterStatistic(wakeup, "VALUE")).isEqualTo(INBOX_WAKEUP_ROWS);
                    }
                }
                if (RESULT_API_CONNECTIONS > 0) {
                    if (deployed != null) {
                        resultApiPort = deployed.resultPort();
                    } else {
                        var resultApi = startHotApi(resultApiLog, true, null);
                        peers.add(resultApi);
                        resultApiPort =
                                DOCKER_PEERS
                                        ? resultApi.container().getMappedPort(PEER_HTTP_PORT)
                                        : awaitApiPort(resultApi, resultApiLog);
                    }
                    double measuredPool =
                            meterStatistic(
                                    apiMeter(resultApiPort, "jdbc.connections.max", null), "VALUE");
                    assertThat(measuredPool)
                            .as("Result API connection pool limit")
                            .isEqualTo(RESULT_API_CONNECTIONS);
                    environment.put("resultApiGeneralConnections", (int) measuredPool);
                }
                if (SEPARATE_STORE_API) {
                    if (deployed == null) {
                        var storeApi = startStoreApi(storeApiLog, server.getAddress().getPort());
                        peers.add(storeApi);
                        storeApiPort =
                                DOCKER_STORE_API
                                        ? storeApi.container().getMappedPort(PEER_HTTP_PORT)
                                        : awaitApiPort(storeApi, storeApiLog);
                    }
                    int reserved = storeWriteIsolation() ? reservedRedemptionConnections : 0;
                    double measuredPool =
                            meterStatistic(
                                    apiMeter(storeApiPort, "jdbc.connections.max", null), "VALUE");
                    assertThat(measuredPool)
                            .as("Store API general connection pool limit")
                            .isEqualTo(API_CONNECTIONS - 1 - reserved);
                    environment.put("apiGeneralConnections", (int) measuredPool);
                    environment.put("apiRedemptionConnections", reserved);
                }
                if (VERIFY_FLOW) {
                    var verified = new LinkedHashMap<String, String>();
                    for (Path log : workerLogs)
                        verifyPeer(
                                verified,
                                log,
                                WORKER_POOL_SIZE,
                                "worker=" + WORKER_BATCH_SIZE,
                                "wait=" + WAIT_FOR_RESULT,
                                "inboxSubscribed=" + INTEGRATED);
                    verifyPeer(
                            verified,
                            hotApiLog,
                            HOT_API_POOL_SIZE - RESULT_API_CONNECTIONS,
                            "wakeupMs=" + (INTEGRATED ? INBOX_WAKEUP_MS : -1),
                            "admission=" + INBOX_ADMISSION_BATCH_SIZE,
                            "wait=" + WAIT_FOR_RESULT,
                            "details="
                                    + (RESULT_API_CONNECTIONS == 0 ? resultVoucherBatchSize : 1));
                    if (RESULT_API_CONNECTIONS > 0)
                        verifyPeer(
                                verified,
                                resultApiLog,
                                RESULT_API_CONNECTIONS,
                                "details=" + resultVoucherBatchSize,
                                "wait=" + WAIT_FOR_RESULT,
                                "resultsSubscribed=true");
                    verifyPeer(
                            verified,
                            storeApiLog,
                            API_CONNECTIONS
                                    - 1
                                    - (storeWriteIsolation() ? reservedRedemptionConnections : 0),
                            "directMs=" + DIRECT_WAIT_MS,
                            "burstWaitMs=" + DIRECT_BURST_WAIT_MS);
                    environment.put("flowPeers", verified);
                    environment.put("flowPeersVerified", true);
                }
                if (LEGACY_CHECK) {
                    checkRollback();
                    Files.writeString(
                            report,
                            json.writerWithDefaultPrettyPrinter()
                                    .writeValueAsString(
                                            Map.of(
                                                    "legacyCheck",
                                                    true,
                                                    "environment",
                                                    environment,
                                                    "verifiedRoutes",
                                                    List.of("BROKER", "SQL_INBOX"),
                                                    "workerJarSha256",
                                                    artifactHash)));
                    return;
                }
                System.out.printf("Warming up %d worker(s)%n", WORKER_COUNT);
                if (inboxProbe) sessionReads = new SessionReadDiagnostics();
                var preheat =
                        warmup(
                                deployed != null
                                        ? deployed::running
                                        : hotApi == null ? null : hotApi::isAlive,
                                hotApiLog);
                warmupComplete = true;
                if (!CAPACITY_CASE.isEmpty()) {
                    assertThat(
                                    DEPLOYED
                                            && SQL_INBOX
                                            && INTEGRATED
                                            && (ENTRY.isEmpty()
                                                    || ("gateway".equals(ENTRY)
                                                            && RESULT_API_CONNECTIONS > 0
                                                            && "nginx".equals(GATEWAY_ENGINE)
                                                            && NEW_CLAIMS_PER_SECOND >= 0)))
                            .isTrue();
                    var capacityGateway =
                            ENTRY.isEmpty()
                                    ? null
                                    : new CapacityGateway(
                                            this, gatewayClient, NEW_CLAIMS_PER_SECOND, report);
                    var result =
                            new LinkedHashMap<String, Object>(
                                    SqlCapacityExercise.run(
                                            this,
                                            jdbc,
                                            CAPACITY_CASE,
                                            SQL_ADMISSION,
                                            capacityGateway));
                    if (capacityGateway != null) {
                        var logs = new ArrayList<>(workerLogs);
                        logs.addAll(List.of(hotApiLog, resultApiLog, storeApiLog));
                        result.put(
                                "compilationScope",
                                CompilationScope.report(
                                        logs, HOT_API_TIER_1, WORKER_TIER_1, API_TIER_1, json));
                    }
                    result.put("environment", environment);
                    result.put("workerJarSha256", artifactHash);
                    result.put("warmup", preheat);
                    Files.writeString(
                            report,
                            json.writerWithDefaultPrettyPrinter().writeValueAsString(result));
                    System.out.printf(
                            "SqlCapacity %s %s passed=%s%n",
                            CAPACITY_CASE, SQL_ADMISSION, result.get("passed"));
                    assertThat(result.get("consistent")).isEqualTo(true);
                    return;
                }
                if (WORKER_CAPACITY) {
                    assertThat(DEPLOYED && INTEGRATED && SQL_INBOX && WORKER_DIAGNOSTICS).isTrue();
                    assertThat(WORKER_COUNT).isEqualTo(3);
                    assertThat(WORKER_POOL_SIZE).isEqualTo(8);
                    assertThat(
                                    API_CONNECTIONS
                                            + HOT_API_POOL_SIZE
                                            + WORKER_COUNT * WORKER_POOL_SIZE)
                            .isEqualTo(40);
                    var fixture = queuedCampaign(WorkerCapacity.STOCK);
                    var experiment =
                            new WorkerCapacity(
                                    jdbc, tx, admissionMapper, redis, fixture.campaignId());
                    var result = experiment.run(workerLogs);
                    long supplied = experiment.supplied();
                    var stats = accounting.inspect(fixture.campaignId());
                    var issued = localIssueAudit(fixture.campaignId(), supplied, stats);
                    var inbox = inboxAudit(fixture.campaignId());
                    boolean reconciled =
                            stats.consistent()
                                    && issued.complete()
                                    && inbox.rows() == supplied
                                    && inbox.pending() == 0
                                    && inbox.occupied() == 0
                                    && inbox.missingDecision() == 0;
                    result.put("stock", fixture);
                    result.put("localIssueAudit", issued);
                    result.put("accounting", stats);
                    result.put("inbox", inbox);
                    result.put("reconciled", reconciled);
                    if (!reconciled) result.put("verdict", "AUDIT_FAILED");
                    result.put("environment", environment);
                    result.put("warmup", preheat);
                    result.put("workerJarSha256", artifactHash);
                    Files.writeString(
                            report,
                            json.writerWithDefaultPrettyPrinter().writeValueAsString(result));
                    System.out.printf(
                            "Worker capacity: %s, %d supplied%n", result.get("verdict"), supplied);
                    return;
                }
                for (String scenario : scenarios) {
                    for (int i = 0; i < rounds; i++) {
                        System.out.printf("Measuring %s %d%n", scenario, i + 1);
                        var result = round(scenario, i + 1, workerLogs, report);
                        if (VERIFY_ACCEPTANCE) {
                            long campaign = publishQueued(16, true);
                            result.put(
                                    "acceptanceExercise",
                                    new AcceptanceExercise(this, deployed, jdbc, campaign).run());
                            assertThat(accounting.inspect(campaign).consistent()).isTrue();
                        }
                        if ("gateway".equals(ENTRY)) {
                            long fixture = publishQueued(8, true);
                            long redemptionFixture = campaign(49, "DIRECT", false);
                            result.put(
                                    "gatewayExercise",
                                    GatewayExercise.run(
                                            deployed,
                                            jdbc,
                                            json,
                                            fixture,
                                            testStoreId(),
                                            redemptionFixture,
                                            seedCards(redemptionFixture, 49)));
                            assertThat(accounting.inspect(fixture).consistent()).isTrue();
                            assertThat(accounting.inspect(redemptionFixture).consistent()).isTrue();
                            assertThat(inboxAudit(fixture).occupied()).isZero();
                        }
                        result.put("environment", environment);
                        result.put("warmup", preheat);
                        result.put("workerJarSha256", artifactHash);
                        if (hotApiPort != 0)
                            result.put("hotApiLog", hotApiLog.getFileName().toString());
                        if (RESULT_API_CONNECTIONS > 0)
                            result.put("resultApiLog", resultApiLog.getFileName().toString());
                        if (SEPARATE_STORE_API)
                            result.put("storeApiLog", storeApiLog.getFileName().toString());
                        if (INGRESS_DIAGNOSTICS)
                            result.put(
                                    "traceLogs",
                                    Map.of(
                                            "ingress",
                                            (hotApiPort == 0 ? ingressLog : hotApiLog)
                                                    .getFileName()
                                                    .toString(),
                                            "worker",
                                            WORKER_DIAGNOSTICS
                                                    ? workerLogs.stream()
                                                            .map(p -> p.getFileName().toString())
                                                            .toList()
                                                    : List.of()));
                        reports.add(result);
                        Files.writeString(
                                report,
                                json.writerWithDefaultPrettyPrinter().writeValueAsString(reports));
                        System.out.printf(
                                "%s %d: %s accepted, %s issued, targetMet=%s%n",
                                scenario,
                                i + 1,
                                result.get("accepted"),
                                result.get("issued"),
                                result.get("targetMet"));
                    }
                }
            } finally {
                stopPeers(peers);
                if (resultHttp != http) resultHttp.close();
                http.close();
            }
        } catch (Exception | AssertionError failure) {
            // The hot API log has been closed. Retain the client/lookup join even on a failed
            // warmup.
            if (sessionReads != null && !warmupComplete) {
                try {
                    var logs = new ArrayList<>(workerLogs);
                    logs.add(hotApiLog);
                    if (RESULT_API_CONNECTIONS > 0) logs.add(resultApiLog);
                    if (SEPARATE_STORE_API) logs.add(storeApiLog);
                    var evidence =
                            Map.of(
                                    "phase",
                                    "warmup",
                                    "mixedStarted",
                                    false,
                                    "hotApiTier1",
                                    HOT_API_TIER_1,
                                    "compilationScope",
                                    CompilationScope.report(
                                            logs, HOT_API_TIER_1, WORKER_TIER_1, API_TIER_1, json),
                                    "workerJarSha256",
                                    artifactHash,
                                    "sessionReads",
                                    sessionReads.report(hotApiLog).warmup());
                    Files.writeString(
                            report.resolveSibling("warmup-failure.json"),
                            json.writerWithDefaultPrettyPrinter().writeValueAsString(evidence));
                } catch (Exception diagnosticFailure) {
                    failure.addSuppressed(diagnosticFailure);
                }
            }
            throw failure;
        } finally {
            if (server != null) server.stop(0);
            http.close();
        }
        // The full evidence has already been written. Avoid rendering multi-MB diagnostics in test
        // logs.
        assertThat(reports).isNotEmpty();
        for (var measured : reports) {
            String label = measured.get("scenario") + " round " + measured.get("round");
            assertThat(measured.get("consistent")).as("%s consistency", label).isEqualTo(true);
            if (Boolean.getBoolean("vf.load.strict")) {
                assertThat(measured.get("targetMet"))
                        .as("%s service target", label)
                        .isEqualTo(true);
            }
        }
    }

    private Map<String, String> deploymentEnvironment(QueuedWorkerDiagnostics probe) {
        var docker = database.getDockerClient();
        String network =
                docker.inspectNetworkCmd().withNetworkId(MQ.network().getId()).exec().getName();
        var env = new LinkedHashMap<String, String>();
        env.put("VF_BENCH_NETWORK", network);
        env.put("VF_BENCH_MQ", MQ.bridgeEndpoint());
        env.put("VF_BENCH_IMAGE", DEPLOYMENT_IMAGE);
        env.put("VF_SQL_ADMISSION_MODE", SQL_ADMISSION);
        env.put("VF_SQL_FEEDBACK_POLICY", SQL_POLICY);
        env.put("VF_DIRECT_BURST_WAIT_MS", Integer.toString(DIRECT_BURST_WAIT_MS));
        env.put("VF_GATEWAY_WORKERS", System.getProperty("vf.load.gatewayWorkers", "1"));
        if (!ENTRY.isEmpty()) env.put("VF_BENCH_ROUTING", ENTRY);
        if ("nginx".equals(GATEWAY_ENGINE)) env.put("VF_BENCH_GATEWAY_ENGINE", GATEWAY_ENGINE);
        if (RESULT_API_CONNECTIONS > 0) env.put("VF_BENCH_SEPARATE_RESULTS", "true");
        if (WORKER_TIER_1) env.put("VF_BENCH_WORKER_TIER_1", "true");
        if (API_TIER_1) env.put("VF_BENCH_API_TIER_1", "true");
        if (!GATEWAY_PATH.isEmpty()) env.put("VF_BENCH_GATEWAY_PATH", GATEWAY_PATH);
        env.put("VF_BENCH_LEGACY", Boolean.toString(LEGACY_CHECK));
        env.put("VF_BENCH_ISSUE_STAGES", Boolean.toString(ISSUE_STAGES));
        env.put("VF_BENCH_WAKEUP_MS", Integer.toString(INBOX_WAKEUP_MS));
        env.put("VF_CLAIM_INBOX_WAKEUP_ROWS", Integer.toString(INBOX_WAKEUP_ROWS));
        env.put("VF_BENCH_INGRESS_LEVEL", TRACE_INGRESS ? "DEBUG" : "INFO");
        env.put("VF_BENCH_BATCH_LOGS", Boolean.toString(INGRESS_OUTPUT == IngressOutput.BATCH));
        if (WORKER_CAPACITY)
            env.put("VF_CLAIM_INBOX_CAPACITY_PER_CAMPAIGN", Integer.toString(WorkerCapacity.SLOTS));
        env.put("VF_BENCH_PROBE", probe.probeJar().toAbsolutePath().toString().replace('\\', '/'));
        env.put("VF_DB_PASSWORD", database.getPassword());
        env.put("VF_CLAIM_TICKET_SECRET", TICKET_KEY);
        env.put("VF_SUPPLIER_DB_PASSWORD", supplierDbPassword);
        for (String key :
                List.of(
                        "VF_MYSQL_ROOT_PASSWORD",
                        "VF_SUPPLIER_MYSQL_ROOT_PASSWORD",
                        "VF_SUPPLIER_API_TOKEN",
                        "VF_SUPPLIER_CALLBACK_SECRET",
                        "VF_DEMO_ADMIN_PASSWORD",
                        "VF_DEMO_USER_PASSWORD")) {
            env.put(key, UUID.randomUUID().toString());
        }
        return env;
    }

    // Cross-check actual simulator rows independently of the application's supplier callback.
    private Map<String, String> deployedSupplierVouchers() throws java.sql.SQLException {
        var vouchers = new HashMap<String, String>();
        try (var connection =
                        java.sql.DriverManager.getConnection(
                                "jdbc:mysql://127.0.0.1:" + supplierDbPort + "/vf_supplier",
                                "vf_supplier",
                                supplierDbPassword);
                var query = connection.createStatement();
                var data =
                        query.executeQuery(
                                "SELECT request_no,voucher_ref FROM supplier_vouchers")) {
            while (data.next()) vouchers.put(data.getString(1), data.getString(2));
        }
        return vouchers;
    }

    // Exercise the default Broker route and the remaining SQL route against the rollback services.
    private void checkRollback() throws Exception {
        for (String dispatch : List.of("BROKER", "SQL_INBOX")) {
            boolean sql = dispatch.equals("SQL_INBOX");
            long campaign = publishQueued(8, sql);
            assertThat(count("SELECT claim_engine_version FROM campaigns WHERE id=?", campaign))
                    .isEqualTo(sql ? 2 : 1);
            var user = users.get(sql ? 1 : 0);
            String url = "/api/campaigns/" + campaign + "/claim";
            var reply = call(storePort(), user, url, "", Map.of());
            assertThat(reply.status).as("Legacy ingress %s", dispatch).isEqualTo(202);
            var receipt = reply.body.path("data");
            var headers = Map.of("X-Claim-Ticket", receipt.path("ticket").asString());
            String status =
                    "/api/me/claims/" + receipt.path("claimId").asString() + "?includeVoucher=true";
            org.awaitility.Awaitility.await()
                    .atMost(Duration.ofSeconds(30))
                    .untilAsserted(
                            () -> {
                                var view =
                                        call(
                                                sql ? hotPort() : storePort(),
                                                user,
                                                status,
                                                null,
                                                headers);
                                assertThat(view.status).isEqualTo(200);
                                assertThat(view.body.path("data").path("status").asString())
                                        .isEqualTo("FULFILLED");
                                assertThat(
                                                view.body
                                                        .path("data")
                                                        .path("voucher")
                                                        .path("redemptionCode")
                                                        .asString(""))
                                        .isNotBlank();
                            });
            assertThat(count("SELECT COUNT(*) FROM user_vouchers WHERE campaign_id=?", campaign))
                    .isOne();
            assertThat(accounting.inspect(campaign).consistent()).isTrue();
            if (sql) assertThat(inboxAudit(campaign).occupied()).isZero();
        }
    }

    private static void verifyPeer(
            Map<String, String> verified, Path log, int pool, String... fields) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        do {
            String text = Files.readString(log, StandardCharsets.ISO_8859_1);
            var line = text.lines().filter(s -> s.contains("VF_FLOW_READY ")).findFirst();
            boolean scanned =
                    !log.getFileName().toString().startsWith("queued-worker")
                            || text.contains("SQL claim inbox worker ready");
            if (line.isPresent() && scanned) {
                String marker = line.get().substring(line.get().indexOf("VF_FLOW_READY "));
                var settings = List.of(marker.split(" "));
                assertThat(settings)
                        .contains(
                                "integrated=" + INTEGRATED,
                                "pool=" + pool,
                                "issueValues=" + ISSUE_VALUES,
                                "issueStages=" + ISSUE_STAGES)
                        .contains(fields);
                verified.put(log.getFileName().toString(), marker);
                return;
            }
            Thread.sleep(50);
        } while (System.nanoTime() < deadline);
        throw new IllegalStateException("Missing SQL readiness evidence in " + log);
    }

    private Map<String, Object> benchmarkEnvironment() throws Exception {
        var docker = org.testcontainers.DockerClientFactory.instance().client().infoCmd().exec();
        var apiPool = jdbc.getDataSource().unwrap(com.zaxxer.hikari.HikariDataSource.class);
        int redemptionConnections = writeIsolationEnabled ? reservedRedemptionConnections : 0;
        var environment = new LinkedHashMap<String, Object>();
        environment.put("hostOperatingSystem", System.getProperty("os.name"));
        environment.put("hostArchitecture", System.getProperty("os.arch"));
        environment.put("javaVersion", System.getProperty("java.version"));
        environment.put("jvmAvailableProcessors", Runtime.getRuntime().availableProcessors());
        environment.put("jvmMaxHeapBytes", Runtime.getRuntime().maxMemory());
        environment.put("dockerServerVersion", docker.getServerVersion());
        environment.put("dockerCpuCount", docker.getNCPU());
        environment.put("dockerMemoryBytes", docker.getMemTotal());
        environment.put("rocketMqFlushDiskType", IsolatedRocketMq.FLUSH_DISK_TYPE);
        environment.put("claimDispatch", SQL_INBOX ? "SQL_INBOX" : "BROKER");
        if (DEPLOYED) {
            environment.put("sqlAdmissionMode", SQL_ADMISSION);
            environment.put("sqlFeedbackPolicy", SQL_POLICY);
            var aof = REDIS.execInContainer("redis-cli", "--raw", "CONFIG", "GET", "appendonly");
            environment.put(
                    "redisAof",
                    aof.getExitCode() == 0
                            && aof.getStdout()
                                    .lines()
                                    .toList()
                                    .equals(List.of("appendonly", "yes")));
            if (!GATEWAY_PATH.isEmpty()) {
                environment.put("gatewayPath", GATEWAY_PATH);
                environment.put("gatewayClient", GATEWAY_CLIENT);
            }
            environment.put("gatewayWorkers", Integer.getInteger("vf.load.gatewayWorkers", 1));
            if (!ENTRY.isEmpty()) environment.put("gatewayEngine", GATEWAY_ENGINE);
            if (!ENTRY.isEmpty()) environment.put("routingClaimConnections", ROUTING_CONNECTIONS);
        }
        environment.put("mysqlStorage", mysqlStorageEvidence());
        var mysqlCapacity =
                jdbc.queryForMap(
                        """
                                SELECT @@GLOBAL.innodb_buffer_pool_size AS bufferPoolBytes,
                                       @@GLOBAL.innodb_redo_log_capacity AS redoCapacityBytes
                                """);
        if (Boolean.getBoolean("vf.load.mysqlWriteHeadroom")) {
            for (var bytes : mysqlCapacity.values())
                assertThat(((Number) bytes).longValue()).isEqualTo(512L << 20);
        }
        environment.put("mysqlCapacity", mysqlCapacity);
        var logSettings =
                jdbc.queryForMap(
                        """
                                SELECT @@GLOBAL.innodb_log_writer_threads + 0 AS dedicatedLogWriters,
                                       @@GLOBAL.binlog_group_commit_sync_delay AS groupSyncDelayUs,
                                       @@GLOBAL.binlog_group_commit_sync_no_delay_count AS groupNoDelayCount
                                """);
        if (Boolean.getBoolean("vf.load.mysqlGroupCommit")) {
            assertThat(((Number) logSettings.get("dedicatedLogWriters")).intValue()).isZero();
            assertThat(((Number) logSettings.get("groupSyncDelayUs")).intValue()).isEqualTo(2000);
            assertThat(((Number) logSettings.get("groupNoDelayCount")).intValue())
                    .isEqualTo(Integer.getInteger("vf.load.mysqlGroupNoDelayCount", 0));
        }
        environment.put("mysqlLogSettings", logSettings);
        environment.put(
                "mysqlDurability",
                jdbc.queryForMap(
                        """
                                SELECT VERSION() AS version,
                                       @@GLOBAL.innodb_flush_log_at_trx_commit AS innodbFlushLogAtTrxCommit,
                                       @@GLOBAL.innodb_flush_method AS innodbFlushMethod,
                                       @@GLOBAL.log_bin AS binaryLogEnabled,
                                       @@GLOBAL.sync_binlog AS syncBinlog
                                """));
        environment.put("apiGeneralConnections", apiPool.getMaximumPoolSize());
        environment.put("directWaitMs", DIRECT_WAIT_MS);
        environment.put("directBurstWaitMs", DIRECT_BURST_WAIT_MS);
        environment.put("integratedClaimFlow", INTEGRATED);
        environment.put("issueValues", ISSUE_VALUES);
        environment.put("issueStages", ISSUE_STAGES);
        if (INTEGRATED) environment.put("inboxWakeupMs", INBOX_WAKEUP_MS);
        if (INTEGRATED) environment.put("inboxWakeupRows", INBOX_WAKEUP_ROWS);
        if (INTEGRATED) environment.put("maxParallelHotResultRequests", QUERY_SLOTS);
        environment.put("directPermitScope", INTEGRATED ? "transaction" : "request");
        environment.put("resultVoucherBatchSize", resultVoucherBatchSize);
        environment.put("apiRedemptionConnections", redemptionConnections);
        environment.put("hotApiConnections", HOT_API_POOL_SIZE);
        environment.put(
                "resultApiLayout",
                RESULT_API_CONNECTIONS > 0 ? "separate-result-api" : "shared-with-hot-api");
        if (RESULT_API_CONNECTIONS > 0)
            environment.put(
                    "resultApiPlacement",
                    DOCKER_PEERS ? "isolated-docker-bridge" : "benchmark-host-native-jvm");
        environment.put(
                "loadLayout",
                SEPARATE_STORE_API
                        ? "driver-and-store-api-separate"
                        : "driver-and-store-api-shared-jvm");
        if (SEPARATE_STORE_API) {
            environment.put("driverFixtureConnections", apiPool.getMaximumPoolSize());
            environment.put(
                    "storeApiPlacement",
                    DOCKER_STORE_API ? "isolated-docker-bridge" : "benchmark-host-native-jvm");
            environment.put("driverAndStoreCpuAllocation", "shared-host-without-affinity");
        }
        environment.put(
                "apiLayout",
                HOT_API_POOL_SIZE == 0
                        ? "shared-hot-and-store-jvm"
                        : "separate-hot-and-store-jvms");
        environment.put(
                "peerPlacement", DOCKER_PEERS ? "isolated-docker-bridge" : "benchmark-host");
        environment.put("hotApiVirtualThreads", Boolean.getBoolean("vf.load.hotApiVirtualThreads"));
        environment.put(
                "hotApiAtomicSessionTouch",
                DEPLOYED || INTEGRATED || Boolean.getBoolean("vf.load.hotApiAtomicSessionTouch"));
        if (DEPLOYED || INTEGRATED) {
            // 独立 JVM 的 Map.of 迭代次序会变化。跨轮核验需要稳定的报告字段顺序。
            environment.put(
                    "compileThresholdScale",
                    new TreeMap<>(Map.of("hot", 0.025, "worker", 0.10, "store", 1.0)));
            environment.put("jdbcLocalSessionState", true);
            environment.put(
                    "httpKeepAliveSeconds",
                    Integer.getInteger("jdk.httpclient.keepalive.timeout", 30));
        }
        environment.put("hotApiInboxEarlyTouch", EARLY_TOUCH);
        environment.put("ingressOutput", INGRESS_DIAGNOSTICS ? INGRESS_OUTPUT.name() : "OFF");
        environment.put("hotApiIsolatedSessionRedis", ISOLATED_SESSION_REDIS);
        environment.put("inboxBatchLookup", INBOX_BATCH_LOOKUP);
        environment.put("hotApiProcessors", hotProcessorHint(false));
        environment.put("hotApiTier1", HOT_API_TIER_1);
        environment.put("workerTier1", WORKER_TIER_1);
        environment.put("mysqlLogSamples", MYSQL_LOG_SAMPLES);
        environment.put("apiTier1", API_TIER_1);
        if (RESULT_API_CONNECTIONS > 0)
            environment.put("resultApiProcessors", hotProcessorHint(true));
        environment.put("apiActiveProcessorCountScope", "JVM sizing hints on shared host");
        environment.put("workerProcessors", Integer.getInteger("vf.load.workerProcessors", 0));
        if (HOT_API_POOL_SIZE > 0 && CONNECTION_ATTRIBUTION)
            environment.put("connectionAttributionApiScope", "store-api");
        if (WORKER_JAR != null)
            environment.put("workerTotalConnections", WORKER_COUNT * WORKER_POOL_SIZE);
        return environment;
    }

    private Map<String, Object> mysqlStorageEvidence() throws Exception {
        String scratch = System.getProperty("vf.load.mysqlScratch", "");
        boolean bind = !scratch.isBlank();
        var mounts =
                database.getCurrentContainerInfo().getMounts().stream()
                        .filter(m -> m.getDestination().getPath().equals("/var/lib/mysql"))
                        .toList();
        assertThat(mounts).hasSize(1);
        var mount = mounts.getFirst();
        // docker-java 3.7's Mount discards the Type property. Named volumes carry a driver and
        // a Docker volume name. For a bind also verify the host-side data files below.
        boolean volume = mount.getName() != null && !mount.getName().isBlank();
        assertThat(volume).as("Docker volume vs host bind").isEqualTo(!bind);
        if (volume) assertThat(mount.getDriver()).isEqualTo("local");
        assertThat(mount.getRW()).isTrue();
        var fs = database.execInContainer("stat", "-f", "-c", "%T", "/var/lib/mysql");
        assertThat(fs.getExitCode()).isZero();
        var location =
                jdbc.queryForMap(
                        """
                                SELECT @@datadir AS dataDir, @@log_bin_basename AS binlogPath,
                                       @@innodb_log_group_home_dir AS redoHome,
                                       @@lower_case_table_names AS lowerCaseTableNames
                                """);
        assertThat(location.get("dataDir")).isEqualTo("/var/lib/mysql/");
        assertThat(location.get("binlogPath").toString()).startsWith("/var/lib/mysql/");
        assertThat(location.get("redoHome").toString())
                .isIn(".", "./", "/var/lib/mysql", "/var/lib/mysql/");
        var evidence = new LinkedHashMap<String, Object>();
        evidence.put("mountType", volume ? "volume" : "bind");
        evidence.put("readWrite", true);
        evidence.put("fileSystem", fs.getStdout().strip());
        evidence.putAll(location);
        if (bind) {
            Path host = Path.of(scratch);
            assertThat(mount.getSource()).endsWith(host.getFileName().toString());
            assertThat(Files.size(host.resolve("auto.cnf"))).isPositive();
            assertThat(Files.isDirectory(host.resolve("#innodb_redo"))).isTrue();
            String prefix = Path.of(location.get("binlogPath").toString()).getFileName().toString();
            assertThat(Files.size(host.resolve(prefix + ".index"))).isPositive();
            evidence.put("hostRoot", host.getRoot().toString());
            evidence.put("hostFilesVerified", true);
        }
        return evidence;
    }

    private ProcessBuilder peerProcess(
            Path log, int poolSize, boolean httpApi, boolean dockerPeer) {
        Path root = Path.of("").toAbsolutePath();
        String jdbcUrl = database.getJdbcUrl();
        if (dockerPeer) {
            var address = URI.create(jdbcUrl.substring("jdbc:".length()));
            jdbcUrl =
                    jdbcUrl.replace("//" + address.getRawAuthority() + "/", "//claim-mysql:3306/");
        }
        var builder =
                new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-Duser.home=" + (dockerPeer ? "/tmp" : root.resolve(".local/java-user")),
                        "-Djava.io.tmpdir=" + (dockerPeer ? "/tmp" : root.resolve(".local/tmp")),
                        "-jar",
                        Path.of(WORKER_JAR).toAbsolutePath().toString(),
                        "--server.port=" + (dockerPeer && httpApi ? PEER_HTTP_PORT : 0),
                        "--spring.datasource.hikari.maximum-pool-size=" + poolSize,
                        "--voucherflow.load.verify-flow=" + VERIFY_FLOW,
                        "--voucherflow.messaging.integrated-claim-flow=" + INTEGRATED,
                        "--voucherflow.messaging.issue-values=" + ISSUE_VALUES,
                        "--voucherflow.load.issue-stages=" + ISSUE_STAGES,
                        "--logging.level.vf.load.issueStages=INFO",
                        "--spring.datasource.url=" + jdbcUrl,
                        "--spring.datasource.username=" + database.getUsername(),
                        "--spring.datasource.password=" + database.getPassword(),
                        "--spring.data.redis.host="
                                + (dockerPeer ? "claim-redis" : REDIS.getHost()),
                        "--spring.data.redis.port="
                                + (dockerPeer ? 6379 : REDIS.getMappedPort(6379)),
                        "--voucherflow.messaging.status-cache-enabled=" + statusCacheEnabled,
                        "--voucherflow.messaging.service-rate=" + queueProperties.serviceRate(),
                        "--voucherflow.messaging.queue-budget=" + queueProperties.queueBudget(),
                        "--voucherflow.messaging.feedback.mode=" + feedbackProperties.mode(),
                        "--voucherflow.messaging.feedback.max-rate=" + feedbackProperties.maxRate(),
                        "--voucherflow.messaging.endpoints="
                                + (dockerPeer ? MQ.bridgeEndpoint() : MQ.endpoint()),
                        "--voucherflow.messaging.ticket-secret=" + TICKET_KEY);
        if (INTEGRATED) {
            // Compile the hot paths during the existing 200 users' warmup, keeping tier 4 enabled.
            if (!httpApi)
                builder.command()
                        .addAll(1, List.of("-Xms384m", "-XX:CompileThresholdScaling=0.10"));
            builder.command()
                    .addAll(
                            List.of(
                                    "--spring.datasource.hikari.data-source-properties.useLocalSessionState=true",
                                    "--spring.datasource.hikari.data-source-properties.cachePrepStmts=true",
                                    "--spring.datasource.hikari.data-source-properties.prepStmtCacheSize=256",
                                    "--spring.datasource.hikari.data-source-properties.prepStmtCacheSqlLimit=4096"));
        }
        if (INGRESS_DIAGNOSTICS) builder.command().add("--voucherflow.load.resource-sampling=true");
        builder.environment().keySet().removeIf(name -> name.startsWith("VF_"));
        return builder.redirectErrorStream(true).redirectOutput(log.toFile());
    }

    private Peer startWorker(Path log, QueuedWorkerDiagnostics probe) throws Exception {
        var builder = peerProcess(log, WORKER_POOL_SIZE, false, DOCKER_PEERS);
        if (COMPARE_CLOCKS) builder.command().add("--voucherflow.load.peer-clock=true");
        int processors = Integer.getInteger("vf.load.workerProcessors", 0);
        if (processors > 0) builder.command().add(1, "-XX:ActiveProcessorCount=" + processors);
        builder.command()
                .addAll(
                        List.of(
                                "--voucherflow.messaging.enabled=true",
                                "--voucherflow.messaging.producer-enabled=false",
                                "--voucherflow.messaging.consumer-enabled=" + !SQL_INBOX,
                                "--voucherflow.messaging.inbox-worker-enabled=" + SQL_INBOX,
                                "--voucherflow.messaging.inbox-worker-parallelism="
                                        + queueProperties.consumerThreads(),
                                "--voucherflow.messaging.inbox-worker-batch-size="
                                        + WORKER_BATCH_SIZE,
                                "--voucherflow.messaging.result-wait-enabled=" + WAIT_FOR_RESULT,
                                "--voucherflow.messaging.result-wait-subscribe-enabled="
                                        + (!INTEGRATED && RESULT_API_CONNECTIONS == 0),
                                "--voucherflow.fulfillment.worker-enabled=false",
                                "--voucherflow.messaging.worker-engine="
                                        + (UNIT_POOL ? "UNIT_POOL" : "COUNTER"),
                                "--voucherflow.inventory.unit-pool-low-water=" + unitPoolLowWater,
                                "--voucherflow.inventory.unit-pool-target=" + unitPoolTarget,
                                "--voucherflow.inventory.unit-pool-refill-ms=" + unitPoolRefillMs,
                                "--voucherflow.messaging.worker-rate=" + WORKER_RATE,
                                "--voucherflow.messaging.worker-batch-size=" + WORKER_BATCH_SIZE,
                                "--voucherflow.messaging.worker-receive-batch-size="
                                        + workerReceiveBatchSize,
                                "--voucherflow.messaging.consumer-threads="
                                        + queueProperties.consumerThreads(),
                                "--voucherflow.messaging.worker-bucket-groups=" + BUCKET_GROUPS,
                                "--logging.level." + COMMIT_LOGGER + "=DEBUG"));
        if (WORKER_DIAGNOSTICS)
            builder.command().add("--logging.level." + DELIVERY_LOGGER + "=DEBUG");
        if (probe != null) probe.enable(builder, Path.of(WORKER_JAR).toAbsolutePath());
        return startPeer(builder, log, false, probe);
    }

    private Peer startHotApi(Path log, boolean resultsOnly, QueuedWorkerDiagnostics probe)
            throws Exception {
        int poolSize =
                resultsOnly ? RESULT_API_CONNECTIONS : HOT_API_POOL_SIZE - RESULT_API_CONNECTIONS;
        var builder = peerProcess(log, poolSize, true, DOCKER_PEERS);
        if (INTEGRATED)
            builder.command().addAll(1, List.of("-Xms768m", "-XX:CompileThresholdScaling=0.025"));
        if (INTEGRATED)
            builder.command()
                    .addAll(
                            List.of(
                                    "--server.tomcat.keep-alive-timeout=90s",
                                    "--server.tomcat.max-keep-alive-requests=10000",
                                    "--server.tomcat.accept-count=1024"));
        if (COMPARE_CLOCKS && !resultsOnly)
            builder.command().add("--voucherflow.load.peer-clock=true");
        int processors = hotProcessorHint(resultsOnly);
        if (processors > 0) builder.command().add(1, "-XX:ActiveProcessorCount=" + processors);
        CompilationScope.configureApi(builder.command(), resultsOnly, HOT_API_TIER_1);
        String campaigns =
                feedbackProperties.campaigns().stream()
                        .sorted()
                        .map(String::valueOf)
                        .collect(java.util.stream.Collectors.joining(","));
        builder.command()
                .addAll(
                        List.of(
                                "--server.address=" + (DOCKER_PEERS ? "0.0.0.0" : "127.0.0.1"),
                                "--spring.threads.virtual.enabled="
                                        + Boolean.getBoolean("vf.load.hotApiVirtualThreads"),
                                "--voucherflow.redis-session-atomic-touch="
                                        + (INTEGRATED
                                                || Boolean.getBoolean(
                                                        "vf.load.hotApiAtomicSessionTouch")),
                                "--voucherflow.redis-inbox-early-touch="
                                        + (EARLY_TOUCH && !resultsOnly),
                                "--voucherflow.messaging.enabled=true",
                                "--voucherflow.messaging.producer-enabled="
                                        + (!resultsOnly && !SQL_INBOX),
                                "--voucherflow.messaging.consumer-enabled=false",
                                "--voucherflow.messaging.inbox-producer-enabled="
                                        + (!resultsOnly && SQL_INBOX),
                                "--voucherflow.messaging.inbox-batch-lookup="
                                        + (!resultsOnly && INBOX_BATCH_LOOKUP),
                                "--voucherflow.messaging.inbox-admission-batch-size="
                                        + INBOX_ADMISSION_BATCH_SIZE,
                                "--voucherflow.messaging.inbox-admission-batch-window-ms="
                                        + INBOX_ADMISSION_BATCH_WINDOW_MS,
                                "--voucherflow.messaging.inbox-wakeup-coalesce-ms="
                                        + INBOX_WAKEUP_MS,
                                "--voucherflow.messaging.inbox-wakeup-rows=" + INBOX_WAKEUP_ROWS,
                                "--voucherflow.messaging.result-wait-enabled=" + WAIT_FOR_RESULT,
                                "--voucherflow.messaging.result-wait-subscribe-enabled="
                                        + (resultsOnly || RESULT_API_CONNECTIONS == 0),
                                "--voucherflow.fulfillment.worker-enabled=false",
                                "--voucherflow.messaging.unit-pool-producer-enabled="
                                        + (!resultsOnly && UNIT_POOL),
                                "--voucherflow.messaging.feedback.campaigns=" + campaigns,
                                "--voucherflow.messaging.status-db-concurrency="
                                        + statusDbConcurrency,
                                "--voucherflow.messaging.status-poll-optimization="
                                        + adaptivePollDelay,
                                "--voucherflow.messaging.initial-poll-backoff="
                                        + initialPollBackoff,
                                "--voucherflow.session-store=redis",
                                "--voucherflow.cache.enabled=true",
                                "--voucherflow.rate-limit.enabled=true",
                                "--voucherflow.rate-limit.user-limit="
                                        + rateLimitProperties.userLimit(),
                                "--voucherflow.rate-limit.window=" + rateLimitProperties.window(),
                                "--voucherflow.rate-limit.queued-rate="
                                        + rateLimitProperties.queuedRate(),
                                "--voucherflow.rate-limit.queued-burst="
                                        + rateLimitProperties.queuedBurst()));
        if (resultsOnly || RESULT_API_CONNECTIONS == 0)
            builder.command()
                    .add(
                            "--voucherflow.messaging.result-voucher-batch-size="
                                    + resultVoucherBatchSize);
        if (TRACE_INGRESS && !resultsOnly)
            builder.command().add("--logging.level." + INGRESS_LOGGER + "=DEBUG");
        if (TRACE_INGRESS && SQL_INBOX && !resultsOnly)
            builder.command().add("--logging.level." + BATCH_LOGGER + "=DEBUG");
        if (probe != null) {
            if (INGRESS_OUTPUT == IngressOutput.BATCH)
                builder.command().add("--voucherflow.load.batch-ingress-logs=true");
            probe.enableInbox(builder, Path.of(WORKER_JAR).toAbsolutePath());
            builder.command()
                    .addAll(
                            List.of(
                                    "--voucherflow.load.isolated-session-redis="
                                            + ISOLATED_SESSION_REDIS,
                                    "--logging.level.vfload.DispatchProbe=INFO",
                                    "--logging.level.vfload.IsolatedSessionRedis=INFO"));
            if (DOCKER_PEERS)
                builder.command()
                        .addAll(
                                List.of(
                                        "--voucherflow.load.listener-probe=true",
                                        "--logging.level.vfload.HotListenerProbe=INFO"));
        }
        return startPeer(builder, log, true, probe);
    }

    private static int hotProcessorHint(boolean resultsOnly) {
        if (RESULT_API_CONNECTIONS == 0 || HOT_API_PROCESSORS == 0) return HOT_API_PROCESSORS;
        if (HOT_API_PROCESSORS == 1) return 1;
        int proportionalShare =
                (int)
                        Math.round(
                                (double) HOT_API_PROCESSORS
                                        * RESULT_API_CONNECTIONS
                                        / HOT_API_POOL_SIZE);
        int resultShare = Math.clamp(proportionalShare, 1, HOT_API_PROCESSORS - 1);
        return resultsOnly ? resultShare : HOT_API_PROCESSORS - resultShare;
    }

    private Peer startStoreApi(Path log, int supplierPort) throws IOException {
        // The driver still reaches the API over loopback. Only the backend database/Redis path
        // changes.
        var builder = peerProcess(log, API_CONNECTIONS - 1, true, DOCKER_STORE_API);
        if (DOCKER_STORE_API) builder.command().add(1, "-XX:ActiveProcessorCount=4");
        if ((INGRESS_DIAGNOSTICS || ISSUE_STAGES) && storeWriteIsolation())
            builder.command().add("--logging.level.vf.load.directClaim=DEBUG");
        builder.command()
                .addAll(
                        List.of(
                                "--server.address=" + (DOCKER_STORE_API ? "0.0.0.0" : "127.0.0.1"),
                                "--voucherflow.messaging.enabled=true",
                                "--voucherflow.messaging.producer-enabled=false",
                                "--voucherflow.messaging.consumer-enabled=false",
                                "--voucherflow.session-store=redis",
                                "--voucherflow.cache.enabled=true",
                                "--voucherflow.rate-limit.enabled=true",
                                "--voucherflow.rate-limit.user-limit="
                                        + rateLimitProperties.userLimit(),
                                "--voucherflow.rate-limit.campaign-limit="
                                        + rateLimitProperties.campaignLimit(),
                                "--voucherflow.rate-limit.window=" + rateLimitProperties.window(),
                                "--voucherflow.write-isolation.enabled=" + storeWriteIsolation(),
                                "--voucherflow.write-isolation.direct-wait-ms=" + DIRECT_WAIT_MS,
                                "--voucherflow.write-isolation.direct-burst-wait-ms="
                                        + DIRECT_BURST_WAIT_MS,
                                "--voucherflow.write-isolation.redeem-connections="
                                        + reservedRedemptionConnections,
                                "--voucherflow.fulfillment.enabled=true",
                                "--voucherflow.fulfillment.base-url=http://"
                                        + (DOCKER_STORE_API ? "host.docker.internal" : "127.0.0.1")
                                        + ":"
                                        + supplierPort,
                                "--voucherflow.fulfillment.api-token=" + supplier.getApiToken(),
                                "--voucherflow.fulfillment.callback-secret="
                                        + supplier.getCallbackSecret()));
        return DOCKER_STORE_API
                ? startPeer(builder, log, true, null)
                : new Peer(builder.start(), null, null);
    }

    private record Peer(Process process, GenericContainer<?> container, OutputStream logOutput)
            implements AutoCloseable {
        boolean isAlive() {
            return process == null ? container.isRunning() : process.isAlive();
        }

        @Override
        public void close() throws Exception {
            if (container != null) {
                try (logOutput) {
                    container.close();
                }
            } else if (!process.waitFor(15, TimeUnit.SECONDS)) {
                process.destroyForcibly().waitFor();
            }
        }
    }

    private static void stopPeers(List<Peer> peers) throws Exception {
        for (Peer peer : peers) {
            if (peer.process() != null) peer.process().destroy();
        }
        Exception failed = null;
        for (Peer peer : peers) {
            try {
                peer.close();
            } catch (Exception ex) {
                if (failed == null) failed = ex;
                else failed.addSuppressed(ex);
            }
        }
        if (failed != null) throw failed;
    }

    private static Peer startPeer(
            ProcessBuilder builder, Path log, boolean hotApi, QueuedWorkerDiagnostics probe)
            throws IOException {
        if (!DOCKER_PEERS) return new Peer(builder.start(), null, null);
        Path hostJar = Path.of(WORKER_JAR).toAbsolutePath();
        var command = new ArrayList<>(builder.command());
        command.set(0, "java");
        command.addAll(
                1, List.of("-Dmq.consoleAppender.enabled=true", "-Drocketmq.log.level=warn"));
        Collections.replaceAll(command, hostJar.toString(), PEER_JAR);
        var container =
                new GenericContainer<>("eclipse-temurin:21-jre")
                        .withNetwork(MQ.network())
                        .withStartupAttempts(1)
                        .withCopyFileToContainer(MountableFile.forHostPath(hostJar), PEER_JAR)
                        .waitingFor(
                                Wait.forLogMessage(".*Started VoucherFlowApplication.*\\n", 1)
                                        .withStartupTimeout(Duration.ofSeconds(60)));
        if (probe != null) {
            Collections.replaceAll(
                    command,
                    "-Dloader.path=" + probe.probeJar().toAbsolutePath(),
                    "-Dloader.path=" + PEER_PROBE);
            container.withCopyFileToContainer(
                    MountableFile.forHostPath(probe.probeJar()), PEER_PROBE);
        }
        if (hotApi) {
            container
                    .withExposedPorts(PEER_HTTP_PORT)
                    .withCreateContainerCmdModifier(
                            cmd ->
                                    cmd.getHostConfig()
                                            .withPortBindings(
                                                    new PortBinding(
                                                            Ports.Binding.bindIp("127.0.0.1"),
                                                            new ExposedPort(PEER_HTTP_PORT))));
        }
        var output = Files.newOutputStream(log);
        try {
            container
                    .withCommand(command.toArray(String[]::new))
                    .withLogConsumer(
                            frame -> {
                                if (frame.getType() == OutputFrame.OutputType.END) return;
                                try {
                                    output.write(frame.getBytes());
                                } catch (IOException e) {
                                    throw new UncheckedIOException(e);
                                }
                            })
                    .start();
            return new Peer(null, container, output);
        } catch (RuntimeException e) {
            try (output;
                    container) {
                throw e;
            }
        }
    }

    private static int awaitApiPort(Peer process, Path log) throws Exception {
        awaitWorkerStartup(List.of(process), List.of(log));
        var portLine = Pattern.compile("Tomcat started on port (\\d+)");
        try (var lines = Files.lines(log, StandardCharsets.ISO_8859_1)) {
            return lines.map(portLine::matcher)
                    .filter(java.util.regex.Matcher::find)
                    .mapToInt(match -> Integer.parseInt(match.group(1)))
                    .findFirst()
                    .orElseThrow(() -> new IllegalStateException("API port missing from " + log));
        }
    }

    private JsonNode hotApiMeter(String name, String tag) throws Exception {
        return apiMeter(hotApiPort, name, tag);
    }

    private JsonNode apiMeter(int targetPort, String name, String tag) throws Exception {
        var reply =
                call(
                        targetPort,
                        admin,
                        "/actuator/metrics/" + name + (tag == null ? "" : "?tag=" + tag),
                        null,
                        Map.of());
        assertThat(reply.status).as("API metric %s", name).isIn(200, 404);
        return reply.status == 404 ? json.createObjectNode() : reply.body;
    }

    private double hotApiMeter(String name, String tag, String statistic) throws Exception {
        return meterStatistic(hotApiMeter(name, tag), statistic);
    }

    private long storeCounter(String name, String flow, String reason) throws Exception {
        if (storeApiPort == 0) {
            var meter = metrics.get(name);
            if (flow != null) meter.tags("flow", flow, "reason", reason);
            return (long) meter.counter().count();
        }
        var meter =
                apiMeter(
                        storeApiPort,
                        name,
                        flow == null ? null : "flow:" + flow + "&tag=reason:" + reason);
        assertThat(meter.path("measurements").isEmpty())
                .as("Missing store counter %s/%s/%s", name, flow, reason)
                .isFalse();
        return (long) meterStatistic(meter, "COUNT");
    }

    private Map<String, Map<String, Long>> storeRejections() throws Exception {
        var counts = new LinkedHashMap<String, Map<String, Long>>();
        for (String flow : List.of("direct", "supplier")) {
            var reasons = new TreeMap<String, Long>();
            for (String reason : List.of("claim_user", "claim_campaign", "concurrency")) {
                reasons.put(reason, storeCounter("vf.claim.direct.rejected", flow, reason));
            }
            counts.put(flow, reasons);
        }
        return counts;
    }

    private static double meterStatistic(JsonNode meter, String statistic) {
        for (var measurement : meter.path("measurements")) {
            if (statistic.equals(measurement.path("statistic").asString("")))
                return measurement.path("value").asDouble();
        }
        return 0;
    }

    private HotApiMetrics hotApiMetrics() throws Exception {
        Map<String, Integer> stages = new LinkedHashMap<>();
        double brokerAckTotalMs = 0;
        for (String stage : QUEUE_STAGES) {
            var meter = hotApiMeter("vf.claim.queue." + stage + ".time", null);
            stages.put(stage, (int) meterStatistic(meter, "COUNT"));
            if ("broker.ack".equals(stage))
                brokerAckTotalMs = 1000 * meterStatistic(meter, "TOTAL_TIME");
        }
        Map<String, Long> rejections = new TreeMap<>();
        for (String scope : List.of("claim_user", "claim_campaign"))
            rejections.put(
                    scope,
                    (long)
                            hotApiMeter(
                                    "voucherflow.admission.requests",
                                    "scope:" + scope + "&tag=outcome:rejected",
                                    "COUNT"));
        Map<String, Long> throttles = new TreeMap<>();
        for (String reason : THROTTLE_REASONS)
            throttles.put(
                    reason,
                    (long)
                            hotApiMeter(
                                    "vf.claim.queue.throttled.reason",
                                    "reason:" + reason,
                                    "COUNT"));
        return new HotApiMetrics(
                stages,
                brokerAckTotalMs,
                (long)
                        meterStatistic(
                                apiMeter(resultPort(), "vf.claim.status.origin", null), "COUNT"),
                (long)
                        meterStatistic(
                                apiMeter(resultPort(), "vf.claim.status.cache", "outcome:hit"),
                                "COUNT"),
                throttles,
                rejections);
    }

    private VoucherResultMetrics voucherResultMetrics() throws Exception {
        int port = hotApiPort == 0 ? 0 : resultPort();
        return new VoucherResultMetrics(
                summaryTotal(port, "vf.claim.result.voucher.batch.rows"),
                timerTotal(port, "vf.claim.result.voucher.origin.time"));
    }

    private record WaitMetrics(
            long saturation,
            long detailTimeout,
            long atCapacity,
            MeterTotal callbacks,
            MeterTotal queueDelayMs,
            long timeouts,
            long rechecks,
            long inlineReads) {
        WaitMetrics minus(WaitMetrics initial) {
            return new WaitMetrics(
                    saturation - initial.saturation,
                    detailTimeout - initial.detailTimeout,
                    atCapacity - initial.atCapacity,
                    callbacks.minus(initial.callbacks),
                    queueDelayMs.minus(initial.queueDelayMs),
                    timeouts - initial.timeouts,
                    rechecks - initial.rechecks,
                    inlineReads - initial.inlineReads);
        }
    }

    private WaitMetrics waitMetrics() throws Exception {
        return new WaitMetrics(
                (long)
                        meterStatistic(
                                apiMeter(resultPort(), "vf.claim.result.wait.read.saturated", null),
                                "COUNT"),
                (long)
                        meterStatistic(
                                apiMeter(resultPort(), "vf.claim.result.wait.detail.timeout", null),
                                "COUNT"),
                (long)
                        meterStatistic(
                                apiMeter(
                                        resultPort(),
                                        "vf.claim.result.wait.capacity.rejections",
                                        null),
                                "COUNT"),
                timerTotal(resultPort(), "vf.claim.result.wait.callback.delay"),
                timerTotal(resultPort(), "vf.claim.result.wait.queue.delay"),
                counterAt(resultPort(), "vf.claim.result.wait.timeout"),
                counterAt(resultPort(), "vf.claim.result.wait.recheck"),
                counterAt(resultPort(), "vf.claim.result.wait.inline"));
    }

    long counterAt(int port, String name) throws Exception {
        return (long) meterStatistic(apiMeter(port, name, null), "COUNT");
    }

    private static ClaimDeliveryEvidence.Latencies publicationDelays(List<Path> logs, long campaign)
            throws IOException {
        var samples = new ArrayList<Long>();
        var pattern = Pattern.compile("VF_INBOX_PUBLISHED " + campaign + " (\\d+) (\\d+)");
        for (var file : logs) {
            try (var reader = Files.newBufferedReader(file, StandardCharsets.ISO_8859_1)) {
                for (String line; (line = reader.readLine()) != null; ) {
                    if (!line.contains("VF_INBOX_PUBLISHED")) continue;
                    var marker = pattern.matcher(line);
                    if (marker.find()) {
                        int rows = Integer.parseInt(marker.group(1));
                        if (rows <= 0 || rows > WORKER_BATCH_SIZE)
                            throw new IllegalStateException("Invalid publication size");
                        samples.addAll(
                                Collections.nCopies(
                                        rows,
                                        Math.ceilDiv(Long.parseLong(marker.group(2)), 1000L)));
                    }
                }
            }
        }
        return ClaimDeliveryEvidence.Latencies.of(samples);
    }

    private InboxAdmissionMetrics inboxAdmissionMetrics() throws Exception {
        String name = "vf.claim.inbox.admission.rejected";
        var reasons = new TreeMap<String, Long>();
        for (String reason : List.of("queue_full", "stopping", "slots_unavailable")) {
            if (hotApiPort == 0) {
                reasons.put(
                        reason, (long) metrics.get(name).tag("reason", reason).counter().count());
            } else {
                var meter = hotApiMeter(name, "reason:" + reason);
                assertThat(meter.path("measurements").isEmpty())
                        .as("Missing inbox rejection counter %s", reason)
                        .isFalse();
                reasons.put(reason, (long) meterStatistic(meter, "COUNT"));
            }
        }
        String prefix = "vf.claim.inbox.admission.";
        boolean probe = hotApiPort > 0 && TRACE_INGRESS;
        return new InboxAdmissionMetrics(
                summaryTotal(hotApiPort, prefix + "batch.rows"),
                timerTotal(hotApiPort, prefix + "queue.time"),
                timerTotal(hotApiPort, prefix + "commit.time"),
                reasons,
                summaryTotal(hotApiPort, prefix + "lookup.rows"),
                inboxCounter(prefix + "lookup.overloaded"),
                inboxCounter(prefix + "lookup.timeouts"),
                inboxCounter(prefix + "withdrawn"),
                INTEGRATED ? inboxCounter("vf.claim.inbox.wakeup.early") : null,
                INTEGRATED ? inboxCounter(prefix + "combined") : null,
                INTEGRATED ? inboxCounter(prefix + "fresh") : null,
                probe ? timerTotal(hotApiPort, prefix + "borrow.writer.ok") : null,
                probe ? timerTotal(hotApiPort, prefix + "borrow.writer.error") : null,
                probe ? timerTotal(hotApiPort, prefix + "borrow.lookup.ok") : null,
                probe ? timerTotal(hotApiPort, prefix + "borrow.lookup.error") : null);
    }

    private Long inboxCounter(String name) throws Exception {
        if (hotApiPort == 0) {
            var meter = metrics.find(name).counter();
            return meter == null ? null : (long) meter.count();
        }
        var meter = hotApiMeter(name, null);
        return meter.has("measurements") ? (long) meterStatistic(meter, "COUNT") : null;
    }

    private MeterTotal summaryTotal(int apiPort, String name) throws Exception {
        if (apiPort == 0) {
            var summary = metrics.find(name).summary();
            return summary == null ? null : new MeterTotal(summary.count(), summary.totalAmount());
        }
        var meter = apiMeter(apiPort, name, null);
        return meter.has("measurements")
                ? new MeterTotal(
                        (long) meterStatistic(meter, "COUNT"), meterStatistic(meter, "TOTAL"))
                : null;
    }

    private MeterTotal timerTotal(int apiPort, String name) throws Exception {
        if (apiPort == 0) {
            var timer = metrics.find(name).timer();
            return timer == null
                    ? null
                    : new MeterTotal(timer.count(), timer.totalTime(TimeUnit.MILLISECONDS));
        }
        var meter = apiMeter(apiPort, name, null);
        return meter.has("measurements")
                ? new MeterTotal(
                        (long) meterStatistic(meter, "COUNT"),
                        1000 * meterStatistic(meter, "TOTAL_TIME"))
                : null;
    }

    private static void awaitWorkerStartup(List<Peer> workers, List<Path> logs) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
        for (int i = 0; i < workers.size(); i++) {
            while (true) {
                if (!workers.get(i).isAlive() || System.nanoTime() >= deadline)
                    throw new IllegalStateException("Worker did not start; see " + logs.get(i));
                try (var lines = Files.lines(logs.get(i), StandardCharsets.ISO_8859_1)) {
                    if (lines.anyMatch(line -> line.contains("Started VoucherFlowApplication")))
                        break;
                }
                Thread.sleep(200);
            }
        }
    }

    private static AutoCloseable captureTrace(String name, Path path) {
        Logger logger = (Logger) org.slf4j.LoggerFactory.getLogger(name);
        var context = logger.getLoggerContext();
        var encoder = new PatternLayoutEncoder();
        encoder.setContext(context);
        encoder.setPattern("%msg%n");
        encoder.start();
        var appender = new FileAppender<ILoggingEvent>();
        appender.setContext(context);
        appender.setEncoder(encoder);
        appender.setAppend(false);
        appender.setFile(path.toString());
        appender.start();
        var previousLevel = logger.getLevel();
        boolean previousAdditivity = logger.isAdditive();
        logger.addAppender(appender);
        logger.setLevel(Level.DEBUG);
        logger.setAdditive(false);
        return () -> {
            logger.setAdditive(previousAdditivity);
            logger.setLevel(previousLevel);
            logger.detachAppender(appender);
            appender.stop();
            encoder.stop();
        };
    }

    static Map<Long, Long> commitTimes(
            List<Path> logs, long campaign, int expected, Map<String, Integer> perWorker)
            throws Exception {
        var event = Pattern.compile("VF_CLAIM_COMMITTED " + campaign + " ([0-9]+) ([0-9]{13})$");
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (true) {
            Map<Long, Long> times = new HashMap<>();
            for (Path log : logs) {
                Set<Long> workerUsers = new java.util.HashSet<>();
                try (var lines = Files.lines(log, StandardCharsets.ISO_8859_1)) {
                    lines.forEach(
                            line -> {
                                var match = event.matcher(line);
                                if (match.find()) {
                                    long user = Long.parseLong(match.group(1));
                                    workerUsers.add(user);
                                    times.merge(user, Long.parseLong(match.group(2)), Math::min);
                                }
                            });
                }
                perWorker.put(log.getFileName().toString(), workerUsers.size());
            }
            if (times.size() >= expected || System.nanoTime() >= deadline) return times;
            Thread.sleep(100);
        }
    }

    record Warmup(
            int count,
            int rate,
            long elapsedMs,
            boolean resultsEnabled,
            String resultProtocol,
            int resultCount,
            long resultsVerified,
            int resultRequests,
            long detailEndpointRequests,
            Map<String, Long> resultOutcomes,
            long resultsElapsedMs,
            boolean overlap,
            WarmupTraffic traffic) {}

    private Warmup warmup(java.util.function.BooleanSupplier hotApi, Path log) throws Exception {
        int size = Integer.getInteger("vf.load.warmupCount", Math.min(200, users.size()));
        int rate = Integer.getInteger("vf.load.warmupRate", 40);
        assertThat(size).as("Warmup uses existing benchmark users").isBetween(0, users.size());
        assertThat(rate).as("Warmup arrivals per second").isPositive();
        if (WARMUP_OVERLAP && (!WARMUP_RESULTS || size < 2))
            throw new IllegalArgumentException(
                    "Overlap requires at least two warmup users and result queries");
        if (size == 0) {
            if (WARMUP_RESULTS)
                throw new IllegalArgumentException("Zero warmup cannot query results");
            // Peers passed their startup and pool checks. Do not send a business readiness probe.
            return new Warmup(0, rate, 0, false, null, 0, 0, 0, 0, Map.of(), 0, false, null);
        }
        long campaign = queuedCampaign(size).campaignId();
        var accepted = new ArrayList<Sample>(size);
        if (hotApi != null) accepted.add(awaitHotApiReceipt(hotApi, log, campaign));
        int first = accepted.size();
        long start = System.nanoTime();
        var clientClock = ClientClock.capture();
        var queries = new ConcurrentLinkedQueue<Long>();
        long allowance = size * Math.ceilDiv(1_000_000_000L, rate) + TimeUnit.SECONDS.toNanos(45);
        var concurrent = WARMUP_OVERLAP ? new LivePolls(start, start + allowance, queries) : null;
        long elapsed;
        try (concurrent) {
            if (concurrent != null && first > 0) concurrent.onReceipt(accepted.getFirst());
            warmupClaims(campaign, size, rate, accepted, start, clientClock, concurrent);
            elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        }
        if (!WARMUP_RESULTS)
            return new Warmup(
                    size, rate, elapsed, false, null, 0, 0, 0, 0, Map.of(), 0, false, null);
        long pollStart = concurrent == null ? System.nanoTime() : start;
        var polls =
                concurrent != null
                        ? concurrent
                        : new LivePolls(pollStart, pollStart + allowance, queries);
        if (concurrent == null) warmupResults(accepted, rate, polls);
        long resultsElapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - pollStart);
        var traffic = WarmupTraffic.summarize(accepted, queries);
        if (WARMUP_OVERLAP && !traffic.observed())
            throw new AssertionError(
                    "No overlapping first checks and POSTs. Increase warmup duration: " + traffic);
        verifyWarmup(campaign, accepted, polls, clientClock);
        return new Warmup(
                size,
                rate,
                elapsed,
                true,
                resultProtocol(),
                size,
                polls.details.size(),
                polls.durations.size(),
                polls.detailRequests.sum(),
                new TreeMap<>(polls.outcomes),
                resultsElapsed,
                WARMUP_OVERLAP,
                traffic);
    }

    private void warmupClaims(
            long campaign,
            int size,
            int rate,
            List<Sample> accepted,
            long start,
            ClientClock clientClock,
            LivePolls concurrent)
            throws Exception {
        int first = accepted.size();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var receipts = new ArrayList<Future<Sample>>();
            for (int i = first; i < size; i++) {
                long due = start + (i - first) * 1_000_000_000L / rate;
                awaitArrival(due);
                var event = new Event("queued", i, 0);
                receipts.add(
                        pool.submit(
                                () -> {
                                    var sample =
                                            execute(
                                                    event,
                                                    clientClock.millis(due),
                                                    clientClock,
                                                    campaign,
                                                    0,
                                                    0,
                                                    List.of());
                                    if (concurrent != null) concurrent.onReceipt(sample);
                                    return sample;
                                }));
            }
            var failures = new TreeMap<String, Integer>();
            for (var receipt : receipts) {
                Sample sample = receipt.get();
                if (sample.valid) accepted.add(sample);
                else failures.merge(sample.code, 1, Integer::sum);
            }
            assertThat(failures).as("Warmup POST failures").isEmpty();
        }
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (count("SELECT COUNT(*) FROM user_vouchers WHERE campaign_id=?", campaign) != size
                || warmupPending(campaign)) {
            if (System.nanoTime() >= end)
                throw new AssertionError("Claim worker did not drain warmup");
            Thread.sleep(100);
        }
    }

    private boolean warmupPending(long campaign) {
        if (SQL_INBOX) {
            return count(
                            "SELECT COUNT(*) FROM claim_inbox WHERE campaign_id=? AND status='PENDING'",
                            campaign)
                    != 0;
        }
        return redis.opsForZSet().zCard("vf:{claim-queue}:accepted") != 0
                || redis.opsForZSet().zCard("vf:{claim-queue}:sending") != 0;
    }

    private void warmupResults(List<Sample> accepted, int rate, LivePolls polls)
            throws InterruptedException {
        long spacing = Math.ceilDiv(1_000_000_000L, rate);
        int inflight = Math.max(1, Math.min(rate, Integer.getInteger("vf.load.inflight", 256)));
        var slots = new Semaphore(inflight);
        try (polls) {
            long due = polls.startNanos;
            for (Sample sample : accepted) {
                awaitArrival(due);
                slots.acquire();
                polls.clients.execute(
                        () -> {
                            try {
                                polls.poll(sample);
                            } finally {
                                slots.release();
                            }
                        });
                due = System.nanoTime() + spacing;
            }
        }
    }

    private void verifyWarmup(
            long campaign, List<Sample> accepted, LivePolls polls, ClientClock clock) {
        var decisions = new HashMap<Long, Decision>();
        decisionsFor(campaign).forEach(decision -> decisions.put(decision.user, decision));
        long verified =
                accepted.stream()
                        .filter(
                                sample -> {
                                    var decision = decisions.get(sample.user);
                                    var visible = polls.terminal.get(sample.user);
                                    var detail = polls.details.get(sample.user);
                                    return decision != null
                                            && Objects.equals(sample.claimId, decision.claimId)
                                            && visible != null
                                            && visible.matches(decision)
                                            && detail != null
                                            && detail.observedNanos != null
                                            && "DETAIL_VERIFIED"
                                                    .equals(
                                                            detail.verify(
                                                                    decision,
                                                                    campaign,
                                                                    clock.millis(
                                                                            detail.observedNanos)));
                                })
                        .count();
        assertThat(verified)
                .as(
                        "Warmup owner voucher results, status outcomes: %s",
                        new TreeMap<>(polls.outcomes))
                .isEqualTo(accepted.size());
    }

    private Sample awaitHotApiReceipt(
            java.util.function.BooleanSupplier process, Path log, long campaign)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        var event = new Event("queued", 0, 0);
        var clientClock = ClientClock.capture();
        while (process.getAsBoolean() && System.nanoTime() < deadline) {
            var probe =
                    execute(
                            event,
                            clientClock.millis(System.nanoTime()),
                            clientClock,
                            campaign,
                            0,
                            0,
                            List.of());
            if (probe.valid) return probe;
            if (probe.status != 0 && probe.status != 503 && probe.status != 429) {
                throw new IllegalStateException(
                        "Hot API warmup rejected: " + probe.code + "; see " + log);
            }
            Thread.sleep(500);
        }
        throw new IllegalStateException("Hot API did not accept a warmup claim; see " + log);
    }

    private Map<String, Object> round(
            String scenario, int round, List<Path> workerLogs, Path reportPath) throws Exception {
        boolean overload = scenario.equals("overload");
        boolean mixed = scenario.equals("mixed") || overload;
        int burstRate = this.burstRate * (overload ? 2 : 1);
        boolean soldout = scenario.equals("soldout");
        int hotCount = burstRate * burstSeconds / (soldout ? 2 : 1);
        int hotStock = soldout ? Math.max(1, hotCount / 10) : hotCount;
        var hotFixture = queuedCampaign(hotStock);
        long hot = hotFixture.campaignId();
        long direct = mixed ? campaign(30 * mixedSeconds, "DIRECT", false) : 0;
        long supplierCampaign = mixed ? campaign(2 * mixedSeconds, "DIRECT", true) : 0;
        long fixture = mixed ? campaign(10 * mixedSeconds, "DIRECT", false) : 0;
        List<Coupon> cards = mixed ? seedCards(fixture, 10 * mixedSeconds) : List.of();
        List<Event> plan = new ArrayList<>();
        int surgeStart = mixed ? Math.min(20, Math.max(0, mixedSeconds - burstSeconds)) : 0;
        add(plan, "queued", burstRate, hotCount, surgeStart);
        if (mixed) {
            add(plan, "direct", 30, 30 * mixedSeconds, 0);
            add(plan, "read", 20, 20 * mixedSeconds, 0);
            add(plan, "redeem", 10, 10 * mixedSeconds, 0);
            add(plan, "supplier", 2, 2 * mixedSeconds, 0);
        }
        plan.sort(Comparator.comparingLong(Event::offset));
        String clientVersion = NEW_CLAIMS_PER_SECOND < 0 ? null : gatewayClient.prepareClaims();
        if (clientVersion != null) assertThat(clientVersion).isEqualTo("22.14.0");
        var samples = new ArrayList<Sample>();
        var slots = new Semaphore(Integer.getInteger("vf.load.inflight", 256));
        var oldestAge = new AtomicLong();
        var peakOrigin = new AtomicLong();
        var minimumRate = new AtomicLong(Long.MAX_VALUE);
        var peakPending = new AtomicLong();
        var pendingSamples = new ConcurrentLinkedQueue<PendingSample>();
        int remoteBefore = DEPLOYED ? deployedSupplierVouchers().size() : remote.size();
        var origins = metrics.counter("vf.claim.status.origin");
        var hits = metrics.counter("vf.claim.status.cache", "outcome", "hit");
        double originsBefore = origins.count(), hitsBefore = hits.count();
        var initialHotApiMetrics = hotApiPort == 0 ? null : hotApiMetrics();
        var initialStoreRejections = mixed ? storeRejections() : null;
        long contended = mixed ? storeCounter("vf.claim.direct.contended", null, null) : 0;
        long granted = mixed ? storeCounter("vf.claim.direct.wait.granted", null, null) : 0;
        var initialVoucherMetrics = INCLUDE_VOUCHER ? voucherResultMetrics() : null;
        var initialWaitMetrics = INTEGRATED ? waitMetrics() : null;
        var initialInboxMetrics = SQL_INBOX ? inboxAdmissionMetrics() : null;
        try (var leaseWindow =
                        CONNECTION_ATTRIBUTION
                                ? new ApiLeaseProbe.Window(
                                        jdbc.getDataSource().unwrap(ApiLeaseProbe.Pool.class),
                                        hot,
                                        direct,
                                        supplierCampaign)
                                : null;
                var diagnostics = QueuedLoadDiagnostics.start(jdbc);
                var redisServer = INGRESS_DIAGNOSTICS ? RedisServerDiagnostics.start(redis) : null;
                var directTime =
                        VERIFY_FLOW && DOCKER_PEERS
                                ? new RedisTimeConnection(
                                        REDIS.getHost(), REDIS.getMappedPort(6379))
                                : null;
                var timeSampler = Executors.newSingleThreadScheduledExecutor();
                var monitor = Executors.newSingleThreadScheduledExecutor()) {
            var comparison =
                    COMPARE_CLOCKS
                            ? new ContainerClockDiagnostics(
                                    workerLogs, reportPath.resolveSibling("queued-hot-api.log"))
                            : null;
            var monitoring =
                    monitor.scheduleAtFixedRate(
                            () -> {
                                var activeOrigin =
                                        metrics.find("vf.claim.status.origin.active").gauge();
                                if (activeOrigin != null)
                                    peakOrigin.accumulateAndGet(
                                            (long) activeOrigin.value(), Math::max);
                                var recommendation =
                                        metrics.find("vf.claim.feedback.recommended.rate").gauge();
                                if (recommendation != null
                                        && Double.isFinite(recommendation.value())) {
                                    minimumRate.accumulateAndGet(
                                            (long) recommendation.value(), Math::min);
                                }
                                var pending = samplePending(hot, comparison);
                                oldestAge.accumulateAndGet(pending.oldestAgeMs(), Math::max);
                                peakPending.accumulateAndGet(pending.pending(), Math::max);
                                pendingSamples.add(pending);
                            },
                            0,
                            250,
                            TimeUnit.MILLISECONDS);
            var clientClock = ClientClock.capture();
            var calibration = new RoundCalibration(clientClock, comparison, directTime);
            for (int reading = 0; reading < 3; reading++)
                calibration.sample(CommitClockEvidence.Phase.BEFORE);
            var anchors =
                    directTime != null && INTEGRATED && mixed && INGRESS_DIAGNOSTICS
                            ? timeSampler.scheduleWithFixedDelay(
                                    calibration::anchor, 20, 20, TimeUnit.MILLISECONDS)
                            : null;
            stageRegistry.beginRound();
            long storeStartMs = System.currentTimeMillis();
            long startNs = System.nanoTime(), startMs = clientClock.millis(startNs);
            var brokerAck = metrics.timer("vf.claim.queue.broker.ack.time");
            var initialThrottleReasons = throttleReasons();
            var initialAdmissionRejections = admissionRejections();
            long initialAckCount = brokerAck.count();
            double initialAckMs = brokerAck.totalTime(TimeUnit.MILLISECONDS);
            long burstStartMs = startMs + surgeStart * 1000L;
            if (sessionReads != null) sessionReads.startWindow(burstStartMs);
            long burstEndMs = burstStartMs + hotCount * 1000L / burstRate;
            long burstStartNs = startNs + TimeUnit.SECONDS.toNanos(surgeStart);
            long burstEndNs = burstStartNs + hotCount * 1_000_000_000L / burstRate;
            if (STORE_PROBE) diagnostics.sampleStore(burstStartNs);
            if (MYSQL_LOG_SAMPLES) diagnostics.scheduleCommitIo(startNs);
            var lockControl =
                    STORE_LOCK_CONTROL
                            ? monitor.schedule(
                                    () -> holdTestCampaign(direct, burstStartNs),
                                    burstStartNs
                                            + TimeUnit.MILLISECONDS.toNanos(25_020)
                                            - System.nanoTime(),
                                    TimeUnit.NANOSECONDS)
                            : null;
            var snapshots =
                    INGRESS_DIAGNOSTICS
                                    && SQL_INBOX
                                    && mixed
                                    && burstSeconds >= 60
                                    && !soldout
                                    && !overload
                            ? MixedCommitSnapshots.schedule(
                                    monitor,
                                    jdbc,
                                    hot,
                                    burstStartNs,
                                    burstSeconds,
                                    clientClock,
                                    users,
                                    burstRate)
                            : null;
            var calibrationTask =
                    monitor.scheduleAtFixedRate(
                            () -> {
                                if (System.nanoTime() < burstEndNs)
                                    calibration.sample(CommitClockEvidence.Phase.DURING);
                            },
                            surgeStart,
                            1,
                            TimeUnit.SECONDS);
            var polls = new LivePolls(startNs, burstEndNs + TimeUnit.SECONDS.toNanos(drainSeconds));
            int minAvailableSlots = slots.availablePermits();
            var transport =
                    INGRESS_DIAGNOSTICS && SQL_INBOX && hotApiPort != 0
                            ? new ClientTransportDiagnostics(
                                    burstStartNs, clientClock, claimTargetPort())
                            : null;
            try (transport;
                    polls;
                    var pool = Executors.newVirtualThreadPerTaskExecutor()) {
                activeTransport = transport;
                if (!ENTRY.isEmpty())
                    routing =
                            new RoutingEvidence(
                                    ENTRY,
                                    hotApiPort,
                                    storeApiPort,
                                    DEPLOYED && RESULT_API_CONNECTIONS > 0,
                                    gatewayPort);
                var futures = new ArrayList<Future<Sample>>();
                for (Event e : plan) {
                    long due = startNs + e.offset;
                    awaitArrival(due);
                    long planned = clientClock.millis(due);
                    if (!slots.tryAcquire()) {
                        minAvailableSlots = 0;
                        samples.add(
                                new Sample(
                                        e,
                                        users.get(e.index % users.size()).id,
                                        planned,
                                        0,
                                        0,
                                        0,
                                        false,
                                        "NOT_SENT",
                                        null,
                                        null,
                                        null,
                                        null,
                                        0,
                                        0,
                                        0));
                        continue;
                    }
                    minAvailableSlots = Math.min(minAvailableSlots, slots.availablePermits());
                    futures.add(
                            pool.submit(
                                    () -> {
                                        try {
                                            Sample result =
                                                    execute(
                                                            e,
                                                            planned,
                                                            clientClock,
                                                            hot,
                                                            direct,
                                                            supplierCampaign,
                                                            cards);
                                            polls.onReceipt(result);
                                            return result;
                                        } finally {
                                            slots.release();
                                        }
                                    }));
                }
                for (var f : futures) samples.add(f.get());
            } finally {
                activeTransport = null;
            }

            // 核对所有计划用户。HTTP 回执丢失的指令也可能已经落库。
            long deadline =
                    Math.max(burstEndMs, startMs + (mixed ? mixedSeconds * 1000L : 0))
                            + drainSeconds * 1000L;
            int accepted =
                    (int)
                            samples.stream()
                                    .filter(s -> s.event.type.equals("queued") && s.valid)
                                    .count();
            var submittedUsers =
                    samples.stream()
                            .filter(
                                    s ->
                                            s.event.type.equals("queued")
                                                    && !s.code.equals("NOT_SENT")
                                                    && s.status != 429)
                            .map(Sample::user)
                            .collect(java.util.stream.Collectors.toSet());
            while (System.currentTimeMillis() < deadline) {
                if (count("SELECT COUNT(*) FROM claim_results WHERE campaign_id=?", hot)
                                >= submittedUsers.size()
                        && (!mixed
                                || count(
                                                "SELECT COUNT(*) FROM fulfillment_orders WHERE campaign_id=? AND status IN ('PENDING','UNKNOWN')",
                                                supplierCampaign)
                                        == 0)) break;
                Thread.sleep(150);
            }
            long leaseWindowEndMs = System.currentTimeMillis();
            long drainEndMs = clientClock.millis(System.nanoTime());
            if (leaseWindow != null) leaseWindow.close();
            List<Decision> decisions = decisionsFor(hot);
            Map<Long, Decision> byUser = new HashMap<>();
            decisions.forEach(d -> byUser.put(d.user, d));
            var hotSamples =
                    samples.stream()
                            .filter(s -> s.event.type.equals("queued"))
                            .sorted(Comparator.comparingInt(s -> s.event.index))
                            .toList();
            long issued = decisions.stream().filter(d -> d.voucher != null).count();
            long rejected =
                    decisions.stream().filter(d -> "OUT_OF_STOCK".equals(d.rejection)).count();
            long lastDecision = decisions.stream().mapToLong(Decision::decidedMs).max().orElse(0);
            var terminalMs = new ArrayList<Long>();
            for (Sample s : hotSamples) {
                Decision d = byUser.get(s.user);
                if (d != null && d.voucher != null)
                    terminalMs.add(Math.max(0, d.completedMs - s.plannedMs));
            }
            var apiDiagnostics = diagnostics.finish();
            var redisStats = redisServer == null ? null : redisServer.finish();
            long statusOrigins = (long) (origins.count() - originsBefore);
            long statusHits = (long) (hits.count() - hitsBefore);
            var finalHotApiMetrics = initialHotApiMetrics == null ? null : hotApiMetrics();
            var resultVoucherMetrics =
                    initialVoucherMetrics == null
                            ? null
                            : voucherResultMetrics().minus(initialVoucherMetrics);
            var inboxMetrics =
                    initialInboxMetrics == null
                            ? null
                            : inboxAdmissionMetrics().minus(initialInboxMetrics);
            if (finalHotApiMetrics != null) {
                statusOrigins =
                        finalHotApiMetrics.statusOrigins - initialHotApiMetrics.statusOrigins;
                statusHits = finalHotApiMetrics.statusHits - initialHotApiMetrics.statusHits;
            }
            long queryMismatch =
                    verifyTickets(
                            hotSamples.stream()
                                    .filter(s -> !polls.terminal.containsKey(s.user))
                                    .toList(),
                            byUser);
            var perWorker = new LinkedHashMap<String, Integer>();
            var committed = commitTimes(workerLogs, hot, decisions.size(), perWorker);
            calibrationTask.cancel(false);
            if (anchors != null) {
                anchors.cancel(false);
                timeSampler.close(); // 等待已发出的 TIME 返回后，再采最后三个锚点。
            }
            long calibrationEnd = clientClock.epochNanos(System.nanoTime());
            for (int reading = 0; reading < 3; reading++)
                calibration.sample(CommitClockEvidence.Phase.AFTER);
            var redisReadings = calibration.redisClock.report("docker-redis-time", burstStartMs);
            var hostReadings = calibration.hostClock.report("client-host", burstStartMs);
            var coverage =
                    anchors == null
                            ? null
                            : calibration.coverage.report(
                                    redisReadings, clientClock.epochNanos(startNs), calibrationEnd);
            var databaseClock = coverage == null ? redisReadings.bounds() : coverage.effective();
            var hostClock = hostReadings.bounds();
            var commitClock = DOCKER_PEERS ? databaseClock : hostClock;
            var comparisonReport =
                    comparison == null ? null : comparison.report(clientClock, burstStartMs, json);
            boolean allDecisionsCaptured =
                    !byUser.isEmpty() && committed.keySet().equals(byUser.keySet());
            long committedDecisionSamples =
                    byUser.keySet().stream().filter(committed::containsKey).count();
            Long committedDrainMs = null;
            if (allDecisionsCaptured && commitClock.valid()) {
                long lastCommit =
                        committed.values().stream()
                                .mapToLong(commitClock::latest)
                                .max()
                                .orElseThrow();
                long lastSent =
                        hotSamples.stream().mapToLong(Sample::startedMs).max().orElseThrow();
                committedDrainMs = Math.max(0, lastCommit - lastSent);
            }
            var committedVoucherMs =
                    hotSamples.stream()
                            .filter(
                                    s ->
                                            byUser.containsKey(s.user)
                                                    && byUser.get(s.user).voucher != null)
                            .filter(s -> commitClock.valid() && committed.containsKey(s.user))
                            .map(s -> commitClock.latest(committed.get(s.user)) - s.plannedMs)
                            .toList();
            var arrivals =
                    deliveryEvidence(
                            hotSamples,
                            byUser,
                            committed,
                            commitClock,
                            databaseClock,
                            polls,
                            startNs,
                            clientClock,
                            hot);
            int hotDurationSeconds = (int) Math.ceil((burstEndMs - burstStartMs) / 1000.0);
            boolean calibrated = commitClock.valid() && databaseClock.valid();
            var delivery =
                    ClaimDeliveryEvidence.summarize(
                            arrivals, burstStartMs, 0, hotDurationSeconds, calibrated);
            long uniqueReceipts =
                    hotSamples.stream()
                            .filter(Sample::valid)
                            .map(Sample::claimId)
                            .distinct()
                            .count();
            long missingAccepted =
                    hotSamples.stream().filter(s -> s.valid && !byUser.containsKey(s.user)).count();
            long decidedWithoutReceipt =
                    hotSamples.stream().filter(s -> !s.valid && byUser.containsKey(s.user)).count();
            long unresolved = submittedUsers.stream().filter(id -> !byUser.containsKey(id)).count();
            var stats = accounting.inspect(hot);
            boolean hotSingleLedger =
                    count("SELECT local_ledger_version FROM campaigns WHERE id=?", hot) == 2;
            long mismatchedHotFacts =
                    hotSamples.stream()
                            .filter(
                                    s -> {
                                        Decision d = byUser.get(s.user);
                                        String expectedClaim =
                                                ClaimCommand.idFor(hot, s.user).toString();
                                        return (s.valid && !expectedClaim.equals(s.claimId))
                                                || (d != null
                                                        && (!expectedClaim.equals(d.claimId)
                                                                || (d.voucher != null
                                                                        && !d.usableAndOwned)));
                                    })
                            .count();
            var inboxAudit = SQL_INBOX ? inboxAudit(hot) : null;
            boolean consistent =
                    stats.consistent()
                            && issued <= hotStock
                            && queryMismatch == 0
                            && accepted > 0
                            && uniqueReceipts == accepted
                            && missingAccepted == 0
                            && unresolved == 0
                            && (inboxAudit == null
                                    || (decidedWithoutReceipt == 0
                                            && inboxAudit.rows() == decisions.size()
                                            && inboxAudit.pending() == 0
                                            && inboxAudit.occupied() == 0
                                            && inboxAudit.missingDecision() == 0))
                            && decisions.size() == issued + rejected
                            && (!soldout ? rejected == 0 : rejected == 0 || issued == hotStock)
                            && stats.voucherCount() == issued
                            && mismatchedHotFacts == 0
                            && stats.reserveCount() == (hotSingleLedger ? 0 : issued)
                            && stats.confirmCount() == (hotSingleLedger ? 0 : issued)
                            && stats.localIssueCount() == (hotSingleLedger ? issued : 0);

            var report = new LinkedHashMap<String, Object>();
            if (routing != null) {
                report.put(
                        "routing",
                        routing.finish(
                                reportPath,
                                samples,
                                arrivals,
                                clientClock,
                                polls.firstSent,
                                polls.firstResponse,
                                polls.firstQueued,
                                NEW_CLAIMS_PER_SECOND));
                if (clientVersion != null)
                    report.put(
                            "connectionPlan",
                            Map.of(
                                    "nodeVersion",
                                    clientVersion,
                                    "warmSockets",
                                    256,
                                    "freshPerSecond",
                                    NEW_CLAIMS_PER_SECOND));
                routing = null;
            }
            if (STORE_PROBE) report.put("storeProbe", true);
            if (lockControl != null) report.put("storeLockControl", lockControl.get());
            report.put("scenario", scenario);
            if (SQL_INBOX && mixed && !soldout && !overload)
                report.put("applicationAudit", ApplicationAudit.report(jdbc, hot, hotSamples));
            report.put("startEpochMs", startMs);
            report.put("redisClockTransport", directTime == null ? "lettuce" : "dedicated-resp");
            report.put("sameHostClock", !DOCKER_PEERS);
            report.put("commitClock", commitClock);
            report.put("databaseClock", databaseClock);
            if (coverage != null) report.put("redisTimeCoverage", coverage);
            if (comparisonReport != null) report.put("clockComparison", comparisonReport);
            if (INGRESS_DIAGNOSTICS)
                report.put(
                        "clockDiagnostics", Map.of("redis", redisReadings, "host", hostReadings));
            report.put("hotCampaignId", hot);
            report.put("claimEngineVersion", UNIT_POOL ? 2 : 1);
            report.put("missingOrMismatchedHotFacts", mismatchedHotFacts);
            if (leaseWindow != null)
                report.put(
                        "connectionAttribution",
                        ConnectionAttribution.report(
                                leaseWindow.samples, workerLogs, startMs, leaseWindowEndMs));
            var windows = new HashMap<Long, CommitBoundaryDiagnostics.CommitWindow>();
            if (WORKER_DIAGNOSTICS)
                report.put(
                        "workerTimeline",
                        QueuedWorkerDiagnostics.timeline(
                                workerLogs,
                                hot,
                                startMs,
                                hotSamples,
                                polls.requestsBySecond,
                                byUser.keySet(),
                                WORKER_POOL_SIZE,
                                windows));
            if (!apiDiagnostics.isEmpty()) {
                report.put("apiDiagnostics", apiDiagnostics);
                if (SEPARATE_STORE_API) report.put("apiDiagnosticsScope", "driver-fixture");
            }
            report.put("worker", WORKER_JAR == null ? "embedded" : "separate-jvm");
            report.put("workerRate", WORKER_RATE);
            report.put(
                    "messagingConfiguration",
                    Map.of(
                            "consumerThreadsPerWorker", queueProperties.consumerThreads(),
                            "workerReceiveBatchSize", workerReceiveBatchSize,
                            "serviceRate", queueProperties.serviceRate(),
                            "queueBudgetMs", queueProperties.queueBudget().toMillis(),
                            "feedbackMaxRate", feedbackProperties.maxRate(),
                            "queuedRate", rateLimitProperties.queuedRate(),
                            "queuedBurst", rateLimitProperties.queuedBurst(),
                            "resultVoucherBatchSize", resultVoucherBatchSize,
                            "localBuckets", Integer.getInteger("vf.load.buckets", 8),
                            "inflightLimit", Integer.getInteger("vf.load.inflight", 256)));
            report.put("writeIsolation", storeWriteIsolation());
            report.put("statusCache", statusCacheEnabled);
            report.put("statusOriginReads", statusOrigins);
            report.put("statusCacheHits", statusHits);
            if (resultVoucherMetrics != null)
                report.put("resultVoucherMetrics", resultVoucherMetrics);
            if (initialWaitMetrics != null) {
                report.put("waitMetrics", waitMetrics().minus(initialWaitMetrics));
                report.put(
                        "peakWaitersSinceStartup",
                        meterStatistic(
                                apiMeter(resultPort(), "vf.claim.result.wait.peak", null),
                                "VALUE"));
                report.put("commitToPublicationMs", publicationDelays(workerLogs, hot));
            }
            report.put(
                    "peakSampledStatusOriginConcurrency",
                    finalHotApiMetrics == null ? peakOrigin.get() : null);
            report.put(
                    "feedbackMode",
                    feedbackProperties.mode().name().toLowerCase(java.util.Locale.ROOT));
            report.put(
                    "minimumSuggestedAdmissionRate",
                    minimumRate.get() == Long.MAX_VALUE ? null : minimumRate.get());
            report.put(
                    "workerBatchSize",
                    Math.min(BUCKET_GROUPS && !UNIT_POOL ? 2 : WORKER_BATCH_SIZE, WORKER_RATE));
            report.put("bucketGroups", BUCKET_GROUPS);
            report.put("singleLedger", hotSingleLedger);
            report.put("workers", WORKER_COUNT);
            report.put("livePollingEnabled", LIVE_POLL);
            report.put("statusPollOptimizationEnabled", adaptivePollDelay);
            report.put("initialPollBackoffEnabled", adaptivePollDelay && initialPollBackoff);
            report.put("workerPoolSizePerJvm", WORKER_JAR == null ? null : WORKER_POOL_SIZE);
            report.put("decisionSamplesByWorker", perWorker);
            var commitTimes = committed.values().stream().sorted().toList();
            int trim = commitTimes.size() / 10;
            int upper = commitTimes.size() - 1 - trim;
            if (upper > trim && commitTimes.get(upper) > commitTimes.get(trim))
                report.put(
                        "middleDecisionsPerSecond",
                        (upper - trim) * 1000.0 / (commitTimes.get(upper) - commitTimes.get(trim)));
            var stageTimings = stageRegistry.timings();
            double meanBrokerAckMs =
                    (brokerAck.totalTime(TimeUnit.MILLISECONDS) - initialAckMs)
                            / Math.max(1, brokerAck.count() - initialAckCount);
            if (finalHotApiMetrics != null) {
                for (String stage : QUEUE_STAGES) {
                    int stageCount =
                            finalHotApiMetrics.stageCounts.get(stage)
                                    - initialHotApiMetrics.stageCounts.get(stage);
                    stageTimings.put(stage, new StageTiming(stageCount, null, null));
                }
                meanBrokerAckMs =
                        (finalHotApiMetrics.brokerAckTotalMs
                                        - initialHotApiMetrics.brokerAckTotalMs)
                                / Math.max(1, stageTimings.get("broker.ack").count());
            }
            report.put("apiStageTimingsMs", stageTimings);
            report.put(
                    "apiStageMetricSource",
                    finalHotApiMetrics == null ? "embedded-api" : "hot-api-actuator");
            if (INGRESS_DIAGNOSTICS) {
                if (transport != null) report.put("clientTransport", transport.report(commitClock));
                report.put("redisServerDiagnostics", redisStats);
                if (DEPLOYED) {
                    // 只读隔离 Redis 的事件类型和时间，避免采集含业务参数的 SLOWLOG。
                    var latency = REDIS.execInContainer("redis-cli", "--json", "LATENCY", "LATEST");
                    if (latency.getExitCode() == 0)
                        report.put("redisLatencyLatest", json.readTree(latency.getStdout()));
                }
                Path log =
                        reportPath.resolveSibling(
                                hotApiPort == 0 ? "queued-api-ingress.log" : "queued-hot-api.log");
                if (TRACE_INGRESS && sessionReads != null)
                    report.put("sessionReads", sessionReads.report(log));
                if (transport != null && DOCKER_PEERS)
                    report.put(
                            "listenerDiagnostics",
                            ListenerDiagnostics.report(
                                    log, burstStartMs, drainEndMs, commitClock, json));
                report.put(
                        "ingressTraceTimings",
                        QueuedIngressDiagnostics.report(
                                log, hot, hotSamples, commitClock, burstStartMs, byUser));
                if (SQL_INBOX && TRACE_INGRESS) {
                    Path batches = hotApiPort == 0 ? log.resolveSibling("queued-inbox.log") : log;
                    var timeouts = new InboxTimeoutDiagnostics();
                    var timeline =
                            hotApiPort == 0
                                    ? null
                                    : new InboxReceiptTimeline(hot, hotSamples, burstStartMs);
                    var batchReport =
                            InboxBatchDiagnostics.report(
                                    batches, hot, burstStartMs, commitClock, timeouts, timeline);
                    report.put("inboxTimeoutTraces", timeouts.report(hot, arrivals));
                    var all = (InboxBatchDiagnostics.Summary) batchReport.get("all");
                    report.put("inboxBatchTimings", batchReport);
                    if (batchReport.get("writerDiagnostics")
                                    instanceof InboxWriterDiagnostics.Report writers
                            && (LOCK_SAMPLES || SESSION_SAMPLES)) {
                        report.put("mysqlSampling", SESSION_SAMPLES ? "SESSION" : "FULL");
                        if (COMPARE_CLOCKS) report.put("mysqlCurrentWaits", mysqlCurrentWaits);
                        report.put(
                                "inboxMysqlObservations",
                                InboxMysqlDiagnostics.report(
                                        writers.attempts(),
                                        apiDiagnostics,
                                        clientClock,
                                        burstStartMs,
                                        commitClock));
                    }
                    boolean tracesComplete =
                            inboxMetrics.batchRows != null
                                    && inboxMetrics.batchRows.count == all.attempts()
                                    && inboxMetrics.batchRows.total == all.attemptedRows();
                    report.put("inboxBatchTracesComplete", tracesComplete);
                    report.put(
                            "inboxFinishBreakdownComplete",
                            tracesComplete && all.finishBreakdownComplete());
                }
                var resourceLogs = new ArrayList<>(workerLogs);
                if (hotApiPort != 0) resourceLogs.add(log);
                if (RESULT_API_CONNECTIONS > 0)
                    resourceLogs.add(log.resolveSibling("queued-result-api.log"));
                if (storeApiPort != 0) resourceLogs.add(log.resolveSibling("queued-store-api.log"));
                var storeClock = DOCKER_STORE_API ? commitClock : hostClock;
                long storeOffset =
                        DOCKER_STORE_API && storeClock.valid()
                                ? (storeClock.lowerClientOffsetMs()
                                                + storeClock.upperClientOffsetMs())
                                        / 2
                                : 0;
                if (storeApiPort != 0
                        && mixed
                        && storeWriteIsolation()
                        && (!DOCKER_STORE_API || storeClock.valid()))
                    report.put(
                            "storeClaimTimings",
                            StoreClaimDiagnostics.report(
                                    log.resolveSibling("queued-store-api.log"),
                                    storeStartMs - storeOffset,
                                    leaseWindowEndMs + 1 - storeOffset));
                if (WORKER_JAR != null) {
                    report.put("hostClock", hostClock);
                    var resources =
                            QueuedIngressDiagnostics.resources(
                                    resourceLogs,
                                    burstStartMs,
                                    drainEndMs,
                                    commitClock,
                                    storeClock,
                                    json);
                    report.put("openingResourceSamples", resources.opening());
                    report.put("resourceWindow", resources);
                    if (INTEGRATED && SQL_INBOX && hotApiPort != 0 && mixed) {
                        report.put(
                                "inboxWorkerDiagnostics",
                                InboxWorkerDiagnostics.report(
                                        resources, WORKER_COUNT, 0L, hotDurationSeconds));
                    }
                    if (sessionReads != null) {
                        report.put(
                                "compilationScope",
                                CompilationScope.report(
                                        resourceLogs,
                                        HOT_API_TIER_1,
                                        WORKER_TIER_1,
                                        API_TIER_1,
                                        json));
                        report.put(
                                "requestResume",
                                RequestResumeDiagnostics.report(
                                        log,
                                        resources.samples().get(log.getFileName().toString()),
                                        burstStartMs,
                                        burstEndMs,
                                        commitClock));
                    }
                    if (storeApiPort != 0 && mixed)
                        report.put(
                                "storeOpening",
                                StoreOpeningDiagnostics.report(
                                        log.resolveSibling("queued-store-api.log"),
                                        samples,
                                        burstStartMs,
                                        storeClock,
                                        resources));
                }
            }
            report.put("sessionStore", sessionStore());
            report.put("meanBrokerAckMs", SQL_INBOX ? null : meanBrokerAckMs);
            report.put("claimDispatch", SQL_INBOX ? "SQL_INBOX" : "BROKER");
            if (inboxAudit != null) {
                report.put("inboxAudit", inboxAudit);
                report.put("inbox503Outcomes", inbox503Outcomes(hotSamples, byUser));
                report.put("inboxAdmissionMetrics", inboxMetrics);
                report.put("inboxAdmissionBatchSize", INBOX_ADMISSION_BATCH_SIZE);
                report.put("inboxAdmissionBatchWindowMs", INBOX_ADMISSION_BATCH_WINDOW_MS);
            }
            report.put("round", round);
            report.put("burstRate", burstRate);
            report.put("hotWindowStartMs", burstStartMs);
            report.put("hotWindowEndMs", burstEndMs);
            report.put("hotWindowOffsetSeconds", surgeStart);
            report.put("hotWindowDurationSeconds", hotDurationSeconds);
            report.put("deliveryEvidenceVersion", 2);
            report.put("resultProtocol", resultProtocol());
            report.put("hotDelivery", delivery);
            if (UNIT_POOL) {
                report.put("hotPoolInitialUnits", hotFixture.initialUnits());
                report.put("hotPoolInitialQuota", hotFixture.initialQuota());
                report.put(
                        "hotPoolSettings",
                        Map.of(
                                "lowWaterPerBucket",
                                unitPoolLowWater,
                                "targetPerBucket",
                                unitPoolTarget,
                                "refillDelayMs",
                                unitPoolRefillMs));
                report.put(
                        "hotPoolRefillBatchesDuringWindow",
                        jdbc.queryForObject(
                                """
                                                SELECT COUNT(*) FROM stock_unit_replenishments WHERE campaign_id=?
                                                AND UNIX_TIMESTAMP(created_at)*1000 >= ? AND UNIX_TIMESTAMP(created_at)*1000 < ?
                                                """,
                                Long.class,
                                hot,
                                databaseClock.valid()
                                        ? burstStartMs - databaseClock.lowerClientOffsetMs()
                                        : burstEndMs,
                                databaseClock.valid()
                                        ? burstEndMs - databaseClock.upperClientOffsetMs() - 1
                                        : burstEndMs));
            }
            report.put("hotStock", hotStock);
            report.put("plannedHot", hotCount);
            long rateLimited = hotSamples.stream().filter(s -> s.status == 429).count();
            var sentHot = hotSamples.stream().filter(s -> s.startedMs > 0).toList();
            long notSent = hotSamples.size() - sentHot.size();
            long sentInWindow =
                    sentHot.stream()
                            .filter(s -> inWindow(s.sentNanos, burstStartNs, burstEndNs))
                            .count();
            boolean strictHotWindowMet = sentInWindow == hotCount;
            report.put("sentHot", sentHot.size());
            report.put("sentInHotWindow", sentInWindow);
            report.put("strictHotWindowMet", strictHotWindowMet);
            report.put(
                    "lastHotSendMs",
                    sentHot.stream()
                            .mapToLong(Sample::startedMs)
                            .boxed()
                            .max(Long::compareTo)
                            .orElse(null));
            report.put(
                    "hotDispatchP95Ms",
                    p95(
                            sentHot.stream()
                                    .map(
                                            s ->
                                                    TimeUnit.NANOSECONDS.toMillis(
                                                            s.sentNanos - startNs - s.event.offset))
                                    .toList()));
            report.put(
                    "hotPlannedBySecond",
                    hotSamples.stream()
                            .collect(
                                    java.util.stream.Collectors.groupingBy(
                                            s -> Math.floorDiv(s.plannedMs - burstStartMs, 1000),
                                            TreeMap::new,
                                            java.util.stream.Collectors.counting())));
            var sendsBySecond =
                    sentHot.stream()
                            .collect(
                                    java.util.stream.Collectors.groupingBy(
                                            s ->
                                                    Math.floorDiv(
                                                            s.sentNanos - burstStartNs,
                                                            1_000_000_000L),
                                            TreeMap::new,
                                            java.util.stream.Collectors.counting()));
            report.put("hotSendsBySecond", sendsBySecond);
            report.put(
                    "hotOpeningSeconds",
                    ClaimOpeningDiagnostics.summarize(
                            arrivals, burstStartMs, hotDurationSeconds, sendsBySecond, calibrated));
            if (SQL_INBOX)
                report.put(
                        "inboxBySecond",
                        InboxOpeningReport.summarize(
                                arrivals,
                                samples,
                                startNs,
                                burstStartMs,
                                hotDurationSeconds,
                                sendsBySecond,
                                calibrated));
            report.put("rateLimitedHot", rateLimited);
            var throttleReasons = throttleReasons();
            var admissionRejections = admissionRejections();
            if (finalHotApiMetrics != null) {
                finalHotApiMetrics.throttles.forEach(
                        (key, count) ->
                                throttleReasons.merge(
                                        key,
                                        count - initialHotApiMetrics.throttles.get(key),
                                        Long::sum));
                finalHotApiMetrics.admissionRejections.forEach(
                        (key, count) ->
                                admissionRejections.merge(
                                        key,
                                        count - initialHotApiMetrics.admissionRejections.get(key),
                                        Long::sum));
            }
            if (mixed) {
                var finalStoreRejections = storeRejections();
                var storeReport = new LinkedHashMap<String, Object>();
                for (var entry : finalStoreRejections.entrySet()) {
                    String flow = entry.getKey();
                    var reasons = counterDeltas(entry.getValue(), initialStoreRejections.get(flow));
                    long observed =
                            samples.stream()
                                    .filter(s -> s.event.type.equals(flow) && s.status == 429)
                                    .count();
                    long counted = reasons.values().stream().mapToLong(Long::longValue).sum();
                    storeReport.put(
                            flow,
                            Map.of(
                                    "client429",
                                    observed,
                                    "byReason",
                                    reasons,
                                    "countsMatch",
                                    observed == counted));
                    // Embedded store Redis rejections are already counted by admissionRejections().
                    if (storeApiPort != 0)
                        reasons.forEach(
                                (reason, count) -> {
                                    if (!reason.equals("concurrency"))
                                        admissionRejections.merge(reason, count, Long::sum);
                                });
                }
                report.put("storeClaimRejections", storeReport);
                if (storeApiPort != 0 && DIRECT_BURST_WAIT_MS > 0 && INTEGRATED) {
                    var limit = apiMeter(storeApiPort, "vf.claim.direct.limit", null);
                    report.put("directConcurrencyLimit", (int) meterStatistic(limit, "VALUE"));
                }
                report.put(
                        "storePermitContention",
                        Map.of(
                                "contended",
                                        storeCounter("vf.claim.direct.contended", null, null)
                                                - contended,
                                "grantedAfterWait",
                                        storeCounter("vf.claim.direct.wait.granted", null, null)
                                                - granted));
            }
            report.put(
                    "queueThrottleReasons", counterDeltas(throttleReasons, initialThrottleReasons));
            report.put(
                    "claimAdmissionRejectionsByScope",
                    counterDeltas(admissionRejections, initialAdmissionRejections));
            report.put("notSentHot", notSent);
            int inflightLimit = Integer.getInteger("vf.load.inflight", 256);
            report.put("inflightLimit", inflightLimit);
            report.put("peakObservedInflight", inflightLimit - minAvailableSlots);
            report.put("inflightLimitReached", minAvailableSlots == 0);
            report.put("mixedSeconds", mixed ? mixedSeconds : 0);
            report.put("accepted", accepted);
            report.put("decisions", decisions.size());
            report.put(
                    "peakDecisionsCommittedPerSecond",
                    decisions.stream()
                            .collect(
                                    java.util.stream.Collectors.groupingBy(
                                            d -> d.decidedMs / 1000,
                                            java.util.stream.Collectors.counting()))
                            .values()
                            .stream()
                            .mapToLong(Long::longValue)
                            .max()
                            .orElse(0));
            report.put("issued", issued);
            report.put("soldOut", rejected);
            report.put("pendingOrUnknown", unresolved);
            report.put("decidedWithoutReceipt", decidedWithoutReceipt);
            report.put("missingAccepted", missingAccepted);
            report.put("requestToVoucherP95Ms", p95(terminalMs));
            report.put("committedDecisionSamples", committedDecisionSamples);
            report.put(
                    "committedDrainMs",
                    unresolved == 0 && missingAccepted == 0 ? committedDrainMs : null);
            report.put("committedVoucherSamples", committedVoucherMs.size());
            report.put(
                    "requestToVoucherCommittedP95Ms",
                    committedVoucherMs.size() == issued && issued > 0
                            ? p95(committedVoucherMs)
                            : null);
            report.put(
                    "drainMs",
                    unresolved == 0 && missingAccepted == 0
                            ? Math.max(0, lastDecision - burstEndMs)
                            : null);
            report.put(
                    "issuedPerSecondIncludingDrain",
                    issued * 1000.0 / Math.max(1, lastDecision - (startMs + 1000L * surgeStart)));
            var byFlow = new LinkedHashMap<String, Object>();
            boolean hotGoal =
                    overload
                            ? rateLimited > 0
                                    && accepted + rateLimited == hotCount
                                    && issued == accepted
                                    && decisions.size() == accepted
                            : issued == hotStock && accepted == hotCount;
            boolean goals =
                    hotGoal
                            && perWorker.values().stream().allMatch(n -> n > 0)
                            && committedDrainMs != null
                            && committedDrainMs <= drainSeconds * 1000L
                            && committedVoucherMs.size() == issued
                            && stageTimings.values().stream().allMatch(t -> t.count() >= accepted)
                            && lastDecision <= burstEndMs + drainSeconds * 1000L
                            && (!soldout || rejected == hotCount - hotStock);
            if (LIVE_POLL) {
                var pollReport = new LinkedHashMap<String, Object>();
                var visibleVoucherMs = new ArrayList<Long>();
                var visibleDecisionMs = new ArrayList<Long>();
                long mismatch = 0;
                for (Sample sample : hotSamples) {
                    Visible view = polls.terminal.get(sample.user);
                    if (!sample.valid || view == null) continue;
                    var decision = byUser.get(sample.user);
                    if (!view.matches(decision)) {
                        mismatch++;
                        continue;
                    }
                    long latency =
                            Math.ceilDiv(
                                    view.observedNanos - startNs - sample.event.offset, 1_000_000);
                    visibleDecisionMs.add(latency);
                    if (view.voucher != null) visibleVoucherMs.add(latency);
                }
                pollReport.put("requests", polls.durations.size());
                var opening =
                        hotSamples.stream()
                                .filter(
                                        s ->
                                                s.event.offset
                                                        < TimeUnit.SECONDS.toNanos(surgeStart + 10))
                                .toList();
                pollReport.put("openingHandoffs", handoffs(opening, polls));
                pollReport.put("allHandoffs", handoffs(hotSamples, polls));
                pollReport.put(
                        "initialRetryAfterSeconds",
                        hotSamples.stream()
                                .filter(Sample::valid)
                                .collect(
                                        java.util.stream.Collectors.groupingBy(
                                                Sample::retrySeconds,
                                                TreeMap::new,
                                                java.util.stream.Collectors.counting())));
                pollReport.put("outcomes", new TreeMap<>(polls.outcomes));
                pollReport.put(
                        "peakRequestsPerSecond",
                        polls.requestsBySecond.values().stream()
                                .mapToLong(Long::longValue)
                                .max()
                                .orElse(0));
                pollReport.put("responseP95Ms", p95(new ArrayList<>(polls.durations)));
                pollReport.put("terminalObserved", polls.terminal.size());
                pollReport.put("unobservedAccepted", accepted - polls.terminal.size());
                pollReport.put("mismatchedTerminal", mismatch);
                pollReport.put("planToVisibleDecisionP95Ms", p95(visibleDecisionMs));
                pollReport.put("planToVisibleVoucherP95Ms", p95(visibleVoucherMs));
                pollReport.put(
                        "actualSendToVisibleVoucherP95Ms", delivery.actualSendToVisible().p95Ms());
                pollReport.put("detailResponses", polls.details.size());
                pollReport.put("detailEndpointRequests", polls.detailRequests.sum());
                pollReport.put("detailsVerified", delivery.detailsVerified());
                pollReport.put("detailsMismatched", delivery.detailsMismatched());
                report.put("livePolling", pollReport);
                queryMismatch += mismatch;
                consistent &= mismatch == 0;
                goals &=
                        polls.terminal.size() == accepted
                                && polls.outcomes.keySet().stream()
                                        .allMatch(
                                                Set.of(
                                                                "FULFILLED",
                                                                "REJECTED",
                                                                "QUEUED",
                                                                "PROCESSING")
                                                        ::contains);
            }
            report.put("queryMismatch", queryMismatch);
            for (String type : plan.stream().map(Event::type).distinct().toList()) {
                var group = samples.stream().filter(s -> s.event.type.equals(type)).toList();
                var histogram = new TreeMap<String, Long>();
                for (Sample s : group) histogram.merge(s.valid ? "OK" : s.code, 1L, Long::sum);
                var good = group.stream().filter(Sample::valid).toList();
                var timings =
                        ClaimDeliveryEvidence.Latencies.of(
                                new ArrayList<>(
                                        good.stream()
                                                .map(
                                                        s ->
                                                                Math.ceilDiv(
                                                                        s.receivedNanos
                                                                                - startNs
                                                                                - s.event.offset,
                                                                        1_000_000))
                                                .toList()));
                long latency = timings.samples() == 0 ? -1 : timings.p95Ms();
                byFlow.put(
                        type,
                        Map.of(
                                "planned", group.size(),
                                "sent", group.stream().filter(s -> s.startedMs > 0).count(),
                                "valid", good.size(),
                                "outcomes", histogram,
                                "dispatchP95Ms",
                                        p95(
                                                good.stream()
                                                        .map(
                                                                s ->
                                                                        Math.ceilDiv(
                                                                                s.sentNanos
                                                                                        - startNs
                                                                                        - s.event
                                                                                                .offset,
                                                                                1_000_000))
                                                        .toList()),
                                "actualSuccessfulP95Ms",
                                        p95(
                                                good.stream()
                                                        .map(
                                                                s ->
                                                                        Math.ceilDiv(
                                                                                s.receivedNanos
                                                                                        - s.sentNanos,
                                                                                1_000_000))
                                                        .toList()),
                                "successfulP95Ms", latency,
                                "successfulP99Ms", timings.samples() == 0 ? -1L : timings.p99Ms()));
                int target =
                        switch (type) {
                            case "queued", "read" -> 200;
                            case "redeem" -> 300;
                            case "direct" -> 500;
                            default -> Integer.MAX_VALUE;
                        };
                long expectedThrottles = overload && type.equals("queued") ? rateLimited : 0;
                goals &= good.size() + expectedThrottles == group.size() && latency <= target;
            }
            if (mixed) {
                var hotRedemption =
                        samples.stream()
                                .filter(s -> s.event.type.equals("redeem") && s.valid)
                                .filter(s -> inWindow(s.sentNanos, burstStartNs, burstEndNs))
                                .toList();
                var hotTimings =
                        ClaimDeliveryEvidence.Latencies.of(
                                new ArrayList<>(
                                        hotRedemption.stream()
                                                .map(
                                                        s ->
                                                                Math.ceilDiv(
                                                                        s.receivedNanos
                                                                                - startNs
                                                                                - s.event.offset,
                                                                        1_000_000))
                                                .toList()));
                report.put(
                        "hotWindowRedemption",
                        Map.of(
                                "samples",
                                hotRedemption.size(),
                                "successfulP95Ms",
                                hotTimings.samples() == 0 ? -1L : hotTimings.p95Ms(),
                                "successfulP99Ms",
                                hotTimings.samples() == 0 ? -1L : hotTimings.p99Ms(),
                                "actualSuccessfulP95Ms",
                                p95(
                                        hotRedemption.stream()
                                                .map(
                                                        s ->
                                                                Math.ceilDiv(
                                                                        s.receivedNanos
                                                                                - s.sentNanos,
                                                                        1_000_000))
                                                .toList())));
                var supplierLatency = new ArrayList<Long>();
                var supplierStarts = new HashMap<Long, Long>();
                samples.stream()
                        .filter(s -> s.event.type.equals("supplier"))
                        .forEach(s -> supplierStarts.put(s.user, s.plannedMs));
                boolean matched = true;
                Map<Long, String> fulfilledSupplier = new HashMap<>();
                var supplierVouchers =
                        DEPLOYED
                                ? deployedSupplierVouchers()
                                : remote.entrySet().stream()
                                        .collect(
                                                java.util.stream.Collectors.toMap(
                                                        Map.Entry::getKey,
                                                        e -> e.getValue().voucherRef()));
                for (var row :
                        jdbc.queryForList(
                                """
                                                                SELECT o.user_id,o.id,o.request_no,v.supplier_voucher_ref,CAST(UNIX_TIMESTAMP(o.completed_at)*1000 AS SIGNED) AS done_ms
                                                                FROM fulfillment_orders o JOIN user_vouchers v ON v.order_id=o.id WHERE o.campaign_id=?
                                                                """,
                                supplierCampaign)) {
                    fulfilledSupplier.put(
                            ((Number) row.get("user_id")).longValue(), row.get("id").toString());
                    var ref = supplierVouchers.get(row.get("request_no").toString());
                    matched &= ref != null && ref.equals(row.get("supplier_voucher_ref"));
                    long completed = ((Number) row.get("done_ms")).longValue();
                    Long planned = supplierStarts.get(((Number) row.get("user_id")).longValue());
                    if (databaseClock.valid()
                            && planned != null
                            && databaseClock.latest(completed) >= planned)
                        supplierLatency.add(databaseClock.latest(completed) - planned);
                }
                var bank = accounting.inspect(fixture);
                Map<Long, String> localVouchers =
                        facts("SELECT user_id,id FROM user_vouchers WHERE campaign_id=?", direct);
                Map<Long, String> redemptionReceipts =
                        facts(
                                """
                                                                SELECT v.user_id,r.id FROM user_vouchers v JOIN redemption_records r ON r.voucher_id=v.id
                                                                WHERE v.campaign_id=? AND r.store_id=v.store_id
                                                                """,
                                fixture);
                long mismatch =
                        samples.stream()
                                .filter(Sample::valid)
                                .filter(
                                        s ->
                                                switch (s.event.type) {
                                                    case "direct" ->
                                                            !Objects.equals(
                                                                    s.resourceId,
                                                                    localVouchers.get(s.user));
                                                    case "supplier" ->
                                                            !Objects.equals(
                                                                    s.resourceId,
                                                                    fulfilledSupplier.get(s.user));
                                                    case "redeem" ->
                                                            !Objects.equals(
                                                                    s.resourceId,
                                                                    redemptionReceipts.get(s.user));
                                                    default -> false;
                                                })
                                .count();
                matched &= supplierVouchers.size() - remoteBefore == fulfilledSupplier.size();
                report.put("missingOrMismatchedBusinessFacts", mismatch);
                var directStats = accounting.inspect(direct);
                consistent &=
                        matched
                                && bank.consistent()
                                && mismatch == 0
                                && directStats.consistent()
                                && accounting.inspect(supplierCampaign).consistent();
                if (SQL_INBOX && !overload) {
                    long directIssued =
                            samples.stream()
                                    .filter(s -> s.valid && s.event.type.equals("direct"))
                                    .count();
                    var hotAudit = localIssueAudit(hot, issued, stats);
                    var directAudit = localIssueAudit(direct, directIssued, directStats);
                    boolean complete = hotAudit.complete() && directAudit.complete();
                    report.put(
                            "localIssueAudit",
                            Map.of("hot", hotAudit, "direct", directAudit, "complete", complete));
                    consistent &= complete;
                }
                report.put("supplierRequestToVoucherP95Ms", p95(supplierLatency));
                report.put("supplierVouchersMatched", matched);
                report.put("redemptions", bank.redemptionCount());
                goals &=
                        supplierLatency.size() == 2 * mixedSeconds
                                && p95(supplierLatency) <= 2000
                                && bank.redemptionCount() == 10 * mixedSeconds;
            }
            report.put("flows", byFlow);
            boolean hotCompleted =
                    accepted == hotCount
                            && decisions.size() == hotCount
                            && consistent
                            && committedDecisionSamples == hotCount
                            && allDecisionsCaptured;
            boolean allPlannedCompleted =
                    hotCompleted
                            && samples.size() == plan.size()
                            && samples.stream().allMatch(Sample::valid);
            boolean allPlannedIssued =
                    allPlannedCompleted
                            && !soldout
                            && issued == hotCount
                            && hotCount > 0
                            && committedVoucherMs.size() == hotCount;
            boolean committedWithin5s = allPlannedIssued && p95(committedVoucherMs) <= 5000;
            boolean drainedWithin5s =
                    hotCompleted && committedDrainMs != null && committedDrainMs <= 5000;
            report.put("voucherCommittedP95Within5s", committedWithin5s);
            boolean committedWithin3s = allPlannedIssued && qualifies(delivery);
            report.put("voucherCommittedP95Within3s", committedWithin3s);
            report.put("allDecisionsDrainedWithin5s", drainedWithin5s);
            report.put("consistent", consistent);
            if (monitoring.isDone()) monitoring.get();
            monitoring.cancel(false);
            report.put("peakTrackedPending", peakPending.get());
            report.put("maxObservedOldestAgeMs", oldestAge.get());
            boolean sustained = burstSeconds >= 60 && !soldout && !overload;
            boolean sustainedThroughputMet = false;
            if (sustained) {
                var interval =
                        throughputSegment(
                                10,
                                burstSeconds - 20,
                                burstStartMs,
                                burstStartNs,
                                sentHot,
                                byUser,
                                committed,
                                commitClock,
                                databaseClock,
                                pendingSamples);
                long expectedCommitted = (long) interval.durationSeconds * burstRate;
                sustainedThroughputMet =
                        allPlannedIssued && interval.meetsThroughput(expectedCommitted);
                report.put("sustainedInterval", interval);
                if (snapshots != null) {
                    boolean audited = hotCompleted && issued == hotCount;
                    var observed = snapshots.report(sentHot, audited, expectedCommitted);
                    report.put("mixedCommitSnapshots", observed);
                    report.put(
                            "jointCommitEvidence",
                            JointCommitEvidence.report(
                                    observed,
                                    audited,
                                    burstStartMs,
                                    expectedCommitted,
                                    sentHot,
                                    byUser,
                                    committed,
                                    windows,
                                    DOCKER_PEERS ? redisReadings : hostReadings,
                                    redisReadings));
                }
                if (snapshots != null && ISSUE_STAGES && UNIT_POOL)
                    report.put(
                            "boundaryStockSources",
                            MixedCommitSnapshots.stockSources(
                                    jdbc,
                                    hot,
                                    arrivals,
                                    burstStartMs + 10_000,
                                    burstEndMs - 10_000));
                if (INGRESS_DIAGNOSTICS && SQL_INBOX)
                    report.put(
                            "commitBoundaries",
                            CommitBoundaryDiagnostics.report(
                                    interval,
                                    burstStartMs,
                                    sentHot,
                                    byUser,
                                    committed,
                                    windows,
                                    DOCKER_PEERS ? redisReadings : hostReadings,
                                    redisReadings));
                report.put("sustainedRequiredCommits", expectedCommitted);
                report.put("sustainedThroughputMet", sustainedThroughputMet);
                report.put(
                        "sustainedOutstandingBasis",
                        "minimum outstanding at start, maximum at end using commit bounds");
            }
            var segments = new ArrayList<ThroughputSegment>();
            var cohorts = new ArrayList<ClaimDeliveryEvidence.Cohort>();
            for (int second = 0; second < hotDurationSeconds; second += 10) {
                int duration = Math.min(10, hotDurationSeconds - second);
                segments.add(
                        throughputSegment(
                                second,
                                duration,
                                burstStartMs,
                                burstStartNs,
                                sentHot,
                                byUser,
                                committed,
                                commitClock,
                                databaseClock,
                                pendingSamples));
                cohorts.add(
                        ClaimDeliveryEvidence.summarize(
                                arrivals, burstStartMs, second, duration, calibrated));
            }
            report.put("hotThroughputSegments", segments);
            report.put("hotArrivalCohorts", cohorts);
            if (!soldout && !overload) {
                goals &= LIVE_POLL && strictHotWindowMet && committedWithin3s && drainedWithin5s;
                goals &= cohorts.stream().allMatch(QueuedClaimLoadCheck::qualifies);
                goals &= !sustained || sustainedThroughputMet;
            }
            report.put(
                    "twoSecondTargetMet",
                    consistent
                            && goals
                            && commitClock.valid()
                            && databaseClock.valid()
                            && delivery.withinTwoSeconds()
                            && cohorts.stream()
                                    .allMatch(ClaimDeliveryEvidence.Cohort::withinTwoSeconds));
            report.put("targetMet", consistent && goals);
            report.put(
                    "peakAcceptedPerSecond",
                    hotSamples.stream()
                            .filter(Sample::valid)
                            .collect(
                                    java.util.stream.Collectors.groupingBy(
                                            s -> (s.responseMs - startMs) / 1000,
                                            java.util.stream.Collectors.counting()))
                            .values()
                            .stream()
                            .mapToLong(Long::longValue)
                            .max()
                            .orElse(0));
            report.put(
                    "distinctAccepted",
                    hotSamples.stream()
                            .filter(Sample::valid)
                            .map(Sample::claimId)
                            .distinct()
                            .count());
            String evidenceName =
                    "%s-%s-%d.jsonl".formatted(reportPath.getFileName(), scenario, round);
            try (var writer = Files.newBufferedWriter(reportPath.resolveSibling(evidenceName))) {
                for (var arrival : arrivals) {
                    writer.write(json.writeValueAsString(arrival));
                    writer.newLine();
                }
            }
            report.put("hotArrivalEvidence", evidenceName);
            if (DEPLOYED && RESULT_API_CONNECTIONS > 0) {
                report.put(
                        "resultReads",
                        resultReads(
                                hot,
                                hotSamples,
                                byUser,
                                arrivals,
                                polls,
                                clientClock,
                                commitClock));
            }
            // 窗口、门店、入口诊断和逐用户证据均已固定。恢复查询不补记首次受理或本人取券。
            if (SQL_INBOX && INGRESS_DIAGNOSTICS) {
                report.put(
                        "inboxReceiptRecovery",
                        InboxReceiptRecovery.inspect(
                                hot,
                                hotSamples,
                                byUser,
                                users,
                                clientClock,
                                (owner, path) -> call(resultPort(), owner, path, null, Map.of())));
            }
            return report;
        }
    }

    // Record only verified owner responses. Standalone probes never count toward burst delivery.
    private Map<String, Object> resultReads(
            long campaign,
            List<Sample> samples,
            Map<Long, Decision> decisions,
            List<ClaimDeliveryEvidence.Arrival> arrivals,
            LivePolls polls,
            ClientClock clock,
            CommitClockEvidence.Bounds commits)
            throws Exception {
        var report = new LinkedHashMap<String, Object>();
        var readyAtDispatch = new ArrayList<Long>();
        var afterReady = new ArrayList<Long>();
        var queueBySecond = new TreeMap<Integer, List<Long>>();
        for (var a : arrivals) {
            var sent = polls.firstSent.get(a.userId());
            var queued = polls.firstQueued.get(a.userId());
            if (queued != null && sent != null) {
                int second = (int) ((a.plannedAtMs() - arrivals.getFirst().plannedAtMs()) / 1000);
                queueBySecond
                        .computeIfAbsent(second, k -> new ArrayList<>())
                        .add(Math.ceilDiv(sent - queued, 1_000_000L));
            }
            if (!commits.valid()
                    || a.workerCommitAtMs() == null
                    || a.firstDetailAtMs() == null
                    || !"DETAIL_VERIFIED".equals(a.detailOutcome())) continue;
            afterReady.add(a.firstDetailAtMs() - commits.earliest(a.workerCommitAtMs()));
            if (sent != null && clock.millis(sent) > a.committedAtMs())
                readyAtDispatch.add(
                        Math.ceilDiv(
                                polls.details.get(a.userId()).observedNanos - sent, 1_000_000L));
        }
        var queues = new TreeMap<Integer, ClaimDeliveryEvidence.Latencies>();
        queueBySecond.forEach(
                (second, values) -> queues.put(second, ClaimDeliveryEvidence.Latencies.of(values)));
        report.put("queueByPlannedSecond", queues);
        report.put("commitToDetailUpper", ClaimDeliveryEvidence.Latencies.of(afterReady));
        report.put(
                "alreadyCommittedAtFirstGet", ClaimDeliveryEvidence.Latencies.of(readyAtDispatch));
        var valid =
                samples.stream()
                        .filter(
                                s ->
                                        s.valid
                                                && decisions.containsKey(s.user)
                                                && decisions.get(s.user).usableAndOwned)
                        .limit(600)
                        .toList();
        report.put("readyProbe", probeReads(campaign, valid, decisions, clock, false));
        report.put("receiptProbe", probeReads(campaign, valid, decisions, clock, true));
        report.put("recoveryQueueMs", timerTotal(storeApiPort, "vf.claim.recovery.queue"));
        report.put("recoveryOriginMs", timerTotal(storeApiPort, "vf.claim.recovery.origin"));
        for (String name : List.of("overflow", "timeout", "unavailable"))
            report.put(name, counterAt(storeApiPort, "vf.claim.recovery." + name));
        return report;
    }

    private Map<String, Object> probeReads(
            long campaign,
            List<Sample> samples,
            Map<Long, Decision> decisions,
            ClientClock clock,
            boolean recovery)
            throws Exception {
        var durations = new ArrayList<Long>();
        var failures = new ConcurrentHashMap<String, Long>();
        var permits = new java.util.concurrent.Semaphore(QUERY_SLOTS);
        var futures = new ArrayList<Future<Long>>();
        try (var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            long start = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(20);
            // 600 ready reads/s, or 30 users/s each making four simultaneous recovery attempts.
            int count = recovery ? Math.min(samples.size(), 30) * 4 : samples.size();
            for (int i = 0; i < count; i++) {
                int index = recovery ? i / 4 : i;
                long due = start + index * 1_000_000_000L / (recovery ? 30 : 600);
                var sample = samples.get(index);
                awaitArrival(due);
                futures.add(
                        clients.submit(
                                () -> {
                                    permits.acquire();
                                    try {
                                        String url =
                                                recovery
                                                        ? "/api/me/claims/by-campaign/" + campaign
                                                        : sample.waitUrl;
                                        var reply =
                                                call(
                                                        resultPort(),
                                                        users.get(sample.event.index),
                                                        url + "?includeVoucher=true",
                                                        null,
                                                        recovery
                                                                ? Map.of()
                                                                : Map.of(
                                                                        "X-Claim-Ticket",
                                                                        sample.ticket));
                                        String outcome =
                                                InboxReceiptRecovery.verify(
                                                        reply,
                                                        decisions.get(sample.user),
                                                        campaign,
                                                        clock.millis(reply.receivedNanos));
                                        if (!"DETAIL_VERIFIED".equals(outcome)) {
                                            failures.merge(outcome, 1L, Long::sum);
                                            return null;
                                        }
                                        return Math.ceilDiv(reply.receivedNanos - due, 1_000_000L);
                                    } finally {
                                        permits.release();
                                    }
                                }));
            }
            for (var f : futures) {
                Long duration = f.get();
                if (duration != null) durations.add(duration);
            }
        }
        return Map.of(
                "sent",
                futures.size(),
                "verified",
                durations.size(),
                "failures",
                failures,
                "planToDetail",
                ClaimDeliveryEvidence.Latencies.of(durations));
    }

    @FunctionalInterface
    interface OwnerLookup {
        Response get(Account owner, String path) throws Exception;
    }

    record InboxReceiptRecovery(
            int eligible,
            int attempted,
            int verified,
            int untested,
            Map<String, Integer> failures) {
        static InboxReceiptRecovery inspect(
                long campaign,
                List<Sample> samples,
                Map<Long, Decision> decisions,
                List<Account> users,
                ClientClock clock,
                OwnerLookup lookup)
                throws InterruptedException {
            String path = "/api/me/claims/by-campaign/" + campaign + "?includeVoucher=true";
            var failures = new TreeMap<String, Integer>();
            int eligible = 0, attempted = 0, verified = 0;
            // 按原计划顺序串行查一次，12 秒后停止发起新请求，单次沿用原 HTTP 超时。
            long start = System.nanoTime();
            for (var sample : samples) {
                var decision = decisions.get(sample.user);
                if (sample.valid
                        || sample.sentNanos == 0
                        || decision == null
                        || decision.voucher == null
                        || !decision.usableAndOwned) continue;
                eligible++;
                if (attempted >= 256 || System.nanoTime() - start >= TimeUnit.SECONDS.toNanos(12))
                    continue;
                var owner = users.get(sample.event.index);
                if (owner.id != sample.user || decision.user != sample.user) continue;
                attempted++;
                String outcome;
                try {
                    var reply = lookup.get(owner, path);
                    outcome = verify(reply, decision, campaign, clock.millis(reply.receivedNanos));
                } catch (InterruptedException ex) {
                    throw ex;
                } catch (Exception ex) {
                    outcome = "ERROR_" + ClientTransportDiagnostics.classify(ex);
                }
                if ("DETAIL_VERIFIED".equals(outcome)) verified++;
                else failures.merge(outcome, 1, Integer::sum);
            }
            return new InboxReceiptRecovery(
                    eligible, attempted, verified, eligible - attempted, failures);
        }

        static String verify(Response reply, Decision decision, long campaign, long observedMs) {
            if (reply.status != 200) return "HTTP_" + reply.status;
            if (!"OK".equals(reply.body.path("code").asString(""))) return "INVALID_ENVELOPE";
            var data = reply.body.path("data");
            if (!ClaimCommand.idFor(campaign, decision.user).toString().equals(decision.claimId)
                    || !decision.claimId.equals(data.path("claimId").asString("")))
                return "CLAIM_MISMATCH";
            var status = data.path("status").asString("");
            if ("QUEUED".equals(status) || "PROCESSING".equals(status)) return "PENDING";
            var result =
                    new Visible(
                            reply.receivedNanos,
                            status,
                            data.path("orderId").asString(null),
                            data.path("voucherId").asString(null),
                            null);
            if (!result.matches(decision)) return "RESULT_MISMATCH";
            var voucher = data.path("voucher");
            if (!voucher.isObject()) return "DETAIL_MISSING_FROM_RESULT";
            return DetailObservation.read(reply.receivedNanos, "DETAIL_RECEIVED", voucher)
                    .verify(decision, campaign, observedMs);
        }
    }

    List<Decision> decisionsFor(long campaign) {
        return jdbc.query(
                """
                                SELECT r.user_id,r.claim_id,r.rejection,r.order_id,v.id,
                                       CAST(UNIX_TIMESTAMP(o.completed_at)*1000 AS SIGNED),
                                       CAST(UNIX_TIMESTAMP(r.decided_at)*1000 AS SIGNED),
                                       o.campaign_id=r.campaign_id AND o.user_id=r.user_id AND o.status='FULFILLED'
                                         AND v.campaign_id=r.campaign_id AND v.user_id=r.user_id
                                         AND v.status='UNUSED' AND v.expires_at>UTC_TIMESTAMP(3)
                                         AND v.store_id=c.store_id AND v.redemption_code IS NOT NULL,
                                       v.store_id,CAST(UNIX_TIMESTAMP(v.expires_at)*1000 AS SIGNED),v.redemption_code
                                FROM claim_results r JOIN campaigns c ON c.id=r.campaign_id
                                LEFT JOIN fulfillment_orders o ON o.id=r.order_id
                                LEFT JOIN user_vouchers v ON v.order_id=o.id WHERE r.campaign_id=?
                                """,
                (rs, i) ->
                        new Decision(
                                rs.getLong(1),
                                rs.getString(2),
                                rs.getString(3),
                                rs.getString(4),
                                rs.getString(5),
                                rs.getLong(6),
                                rs.getLong(7),
                                rs.getBoolean(8),
                                rs.getString(9),
                                rs.getLong(10),
                                rs.getString(11)),
                campaign);
    }

    private static Map<String, Object> handoffs(List<Sample> samples, LivePolls polls) {
        var dispatch = new ArrayList<Long>();
        var schedule = new ArrayList<Long>();
        var permit = new ArrayList<Long>();
        var roundTrip = new ArrayList<Long>();
        var remaining = new ArrayList<Long>();
        for (var sample : samples) {
            var sent = polls.firstSent.get(sample.user);
            var queued = polls.firstQueued.get(sample.user);
            if (queued != null)
                schedule.add(Math.ceilDiv(queued - sample.receivedNanos, 1_000_000L));
            if (sent != null && queued != null) permit.add(Math.ceilDiv(sent - queued, 1_000_000L));
            var response = polls.firstResponse.get(sample.user);
            var detail = polls.details.get(sample.user);
            if (sent != null) dispatch.add(Math.ceilDiv(sent - sample.receivedNanos, 1_000_000L));
            if (response == null || sent == null) continue;
            roundTrip.add(Math.ceilDiv(response - sent, 1_000_000L));
            if (detail != null && detail.observedNanos != null)
                remaining.add(Math.ceilDiv(detail.observedNanos - response, 1_000_000L));
        }
        return Map.of(
                "receiptToFirstGet",
                ClaimDeliveryEvidence.Latencies.of(dispatch),
                "receiptToQueue",
                ClaimDeliveryEvidence.Latencies.of(schedule),
                "queueToPermit",
                ClaimDeliveryEvidence.Latencies.of(permit),
                "firstGetToBody",
                ClaimDeliveryEvidence.Latencies.of(roundTrip),
                "firstBodyToDetail",
                ClaimDeliveryEvidence.Latencies.of(remaining));
    }

    private static String resultProtocol() {
        String protocol = WAIT_FOR_RESULT ? "wait" : LIVE_POLL ? "poll" : "verify-after-run";
        return INCLUDE_VOUCHER ? protocol + "-with-voucher" : protocol;
    }

    // 正对照只锁本次临时创建的门店活动。复用驱动连接读取阻塞关系，不改库存或事务配置。
    private Map<String, Object> holdTestCampaign(long campaignId, long hotStart) {
        var control = new LinkedHashMap<String, Object>();
        tx.executeWithoutResult(
                status -> {
                    jdbc.queryForObject(
                            "SELECT id FROM campaigns WHERE id=? FOR UPDATE",
                            Long.class,
                            campaignId);
                    control.put("acquiredUs", (System.nanoTime() - hotStart) / 1000);
                    pauseUntil(hotStart + TimeUnit.MILLISECONDS.toNanos(25_425));
                    control.put(
                            "waiters",
                            jdbc.queryForList(
                                    """
                                        SELECT DISTINCT waiter.PROCESSLIST_ID
                                        FROM performance_schema.data_lock_waits w
                                        JOIN performance_schema.threads waiter ON waiter.THREAD_ID=w.REQUESTING_THREAD_ID
                                        JOIN performance_schema.threads holder ON holder.THREAD_ID=w.BLOCKING_THREAD_ID
                                        WHERE holder.PROCESSLIST_ID=CONNECTION_ID()
                                        """,
                                    Long.class));
                    pauseUntil(hotStart + TimeUnit.MILLISECONDS.toNanos(25_490));
                    status.setRollbackOnly();
                    control.put("releaseRequestedUs", (System.nanoTime() - hotStart) / 1000);
                });
        control.put("releasedUs", (System.nanoTime() - hotStart) / 1000);
        return control;
    }

    private static void pauseUntil(long deadline) {
        long left;
        while ((left = deadline - System.nanoTime()) > 0 && !Thread.currentThread().isInterrupted())
            java.util.concurrent.locks.LockSupport.parkNanos(left);
    }

    static void awaitArrival(long due) throws InterruptedException {
        ArrivalPacer.awaitArrival(due);
    }

    private static void add(List<Event> plan, String type, int rate, int count, int startSeconds) {
        for (int i = 0; i < count; i++)
            plan.add(
                    new Event(
                            type,
                            i,
                            TimeUnit.SECONDS.toNanos(startSeconds) + i * 1_000_000_000L / rate));
    }

    private static boolean inWindow(long timestamp, long start, long end) {
        return timestamp >= start && timestamp < end;
    }

    private static boolean qualifies(ClaimDeliveryEvidence.Cohort cohort) {
        return cohort.planned() > 0
                && cohort.planned() == cohort.sent()
                && cohort.planned() == cohort.accepted()
                && cohort.missingCommit() == 0
                && cohort.missingVisible() == 0
                && cohort.invalidTimeline() == 0
                && cohort.issuedWithin3s() * 100L >= cohort.planned() * 95L
                && cohort.actualSendToCommit().p95Ms() <= 3000
                && cohort.planToCommit().p95Ms() <= 3000;
    }

    private static List<ClaimDeliveryEvidence.Arrival> deliveryEvidence(
            List<Sample> samples,
            Map<Long, Decision> decisions,
            Map<Long, Long> committed,
            CommitClockEvidence.Bounds commitClock,
            CommitClockEvidence.Bounds databaseClock,
            LivePolls polls,
            long roundStartNanos,
            ClientClock clientClock,
            long campaignId) {
        return samples.stream()
                .map(
                        sample -> {
                            var decision = decisions.get(sample.user);
                            var visible = polls.terminal.get(sample.user);
                            var detail = polls.details.get(sample.user);
                            long scheduled = roundStartNanos + sample.event.offset;
                            boolean matched =
                                    decision != null
                                            && decision.usableAndOwned
                                            && Objects.equals(sample.claimId, decision.claimId);
                            Long visibleNanos =
                                    visible != null
                                                    && visible.matches(decision)
                                                    && decision.voucher != null
                                            ? visible.observedNanos
                                            : null;
                            Long detailMs =
                                    detail != null && detail.observedNanos != null
                                            ? clientClock.millis(detail.observedNanos)
                                            : null;
                            String detailOutcome =
                                    detail == null
                                            ? "DETAIL_NOT_OBSERVED"
                                            : detail.verify(
                                                    decision,
                                                    campaignId,
                                                    detailMs == null ? 0 : detailMs);
                            if (detail != null && visibleNanos == null)
                                detailOutcome = "DETAIL_MISMATCH";
                            Long windowDetailNanos =
                                    detail == null
                                                    || detail.observedNanos == null
                                                    || visibleNanos == null
                                            ? null
                                            : detail.observedNanos - scheduled;
                            Long workerTimestamp = committed.get(sample.user);
                            return new ClaimDeliveryEvidence.Arrival(
                                    sample.user,
                                    sample.claimId,
                                    sample.plannedMs,
                                    sample.startedMs == 0 ? null : sample.startedMs,
                                    sample.responseMs == 0 ? null : sample.responseMs,
                                    sample.status,
                                    sample.code,
                                    sample.valid,
                                    decision == null ? null : decision.order,
                                    decision == null ? null : decision.voucher,
                                    matched,
                                    workerTimestamp == null || !commitClock.valid()
                                            ? null
                                            : commitClock.latest(workerTimestamp),
                                    visibleNanos == null ? null : clientClock.millis(visibleNanos),
                                    polls.requestsByUser.getOrDefault(sample.user, 0),
                                    sample.startedMs == 0 ? null : sample.sentNanos - scheduled,
                                    decision == null || !databaseClock.valid()
                                            ? null
                                            : databaseClock.earliest(decision.decidedMs),
                                    detailMs,
                                    detailOutcome,
                                    sample.valid ? sample.receivedNanos - scheduled : null,
                                    visibleNanos == null ? null : visibleNanos - scheduled,
                                    windowDetailNanos,
                                    workerTimestamp);
                        })
                .toList();
    }

    static ThroughputSegment throughputSegment(
            int second,
            int durationSeconds,
            long hotStart,
            long hotStartNanos,
            List<Sample> sent,
            Map<Long, Decision> byUser,
            Map<Long, Long> committed,
            CommitClockEvidence.Bounds commitClock,
            CommitClockEvidence.Bounds databaseClock,
            Iterable<PendingSample> pendingSamples) {
        long start = hotStart + second * 1000L;
        long end = start + durationSeconds * 1000L;
        long startNanos = hotStartNanos + TimeUnit.SECONDS.toNanos(second);
        long endNanos = startNanos + TimeUnit.SECONDS.toNanos(durationSeconds);
        long sentCount = 0, acceptedCount = 0, committedCount = 0;
        long outstandingAtStart = 0, outstandingAtEnd = 0;
        boolean calibrated = commitClock.valid() && databaseClock.valid();
        for (Sample sample : sent) {
            if (inWindow(sample.sentNanos, startNanos, endNanos)) sentCount++;
            if (sample.valid && inWindow(sample.responseMs, start, end)) acceptedCount++;
            if (!calibrated) continue;
            Decision decision = byUser.get(sample.user);
            Long committedAt = committed.get(sample.user);
            Long lowerCommit = decision != null ? databaseClock.earliest(decision.decidedMs) : null;
            Long upperCommit = committedAt != null ? commitClock.latest(committedAt) : null;
            if (decision != null
                    && decision.usableAndOwned
                    && lowerCommit != null
                    && upperCommit != null
                    && lowerCommit <= upperCommit
                    && lowerCommit >= start
                    && upperCommit < end) committedCount++;
            if (sample.valid
                    && sample.responseMs < start
                    && lowerCommit != null
                    && lowerCommit >= start) outstandingAtStart++;
            if (sample.valid
                    && sample.responseMs < end
                    && (upperCommit == null || upperCommit >= end)) outstandingAtEnd++;
        }
        long peakPending = 0, maxOldestAge = 0;
        for (PendingSample sample : pendingSamples) {
            if (inWindow(sample.sampledMs, start, end)) {
                peakPending = Math.max(peakPending, sample.pending);
                maxOldestAge = Math.max(maxOldestAge, sample.oldestAgeMs);
            }
        }
        return new ThroughputSegment(
                second,
                durationSeconds,
                sentCount,
                acceptedCount,
                calibrated ? committedCount : null,
                calibrated ? outstandingAtStart : null,
                calibrated ? outstandingAtEnd : null,
                peakPending,
                maxOldestAge);
    }

    private PendingSample samplePending(long campaign, ContainerClockDiagnostics comparison) {
        if (SQL_INBOX) {
            String clockColumn =
                    comparison == null
                            ? ""
                            : "TIMESTAMPDIFF(MICROSECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP(6)) AS clock_us, ";
            record Snapshot(PendingSample pending, Long micros) {}
            long before = System.nanoTime();
            var snapshot =
                    jdbc.queryForObject(
                            "SELECT "
                                    + clockColumn
                                    + """
                                               COUNT(*) AS count_pending,
                                               COALESCE(TIMESTAMPDIFF(MICROSECOND, MIN(accepted_at), UTC_TIMESTAMP(3)) DIV 1000, 0) AS oldest_ms
                                        FROM claim_inbox WHERE campaign_id=? AND status='PENDING'
                                        """,
                            (r, i) ->
                                    new Snapshot(
                                            new PendingSample(
                                                    System.currentTimeMillis(),
                                                    r.getLong("count_pending"),
                                                    Math.max(0, r.getLong("oldest_ms"))),
                                            comparison == null
                                                    ? null
                                                    : r.getObject("clock_us", Long.class)),
                            campaign);
            if (comparison != null) comparison.mysql(before, System.nanoTime(), snapshot.micros());
            return snapshot.pending();
        }
        String key = "vf:{claim-queue}:accepted";
        var oldest = redis.opsForZSet().rangeWithScores(key, 0, 0);
        long pending = redis.opsForZSet().zCard(key);
        long now = System.currentTimeMillis();
        long age =
                oldest == null || oldest.isEmpty()
                        ? 0
                        : Math.max(0, now - oldest.iterator().next().getScore().longValue());
        return new PendingSample(now, pending, age);
    }

    private static Map<String, Inbox503Outcome> inbox503Outcomes(
            List<Sample> samples, Map<Long, Decision> byUser) {
        var outcomes = new TreeMap<String, Inbox503Outcome>();
        var failures =
                samples.stream()
                        .filter(s -> s.status == 503)
                        .collect(java.util.stream.Collectors.groupingBy(Sample::code));
        failures.forEach(
                (code, requests) -> {
                    var decided =
                            requests.stream()
                                    .map(s -> byUser.get(s.user))
                                    .filter(Objects::nonNull)
                                    .toList();
                    outcomes.put(
                            code,
                            new Inbox503Outcome(
                                    requests.size(),
                                    decided.size(),
                                    requests.size() - decided.size(),
                                    decided.stream().filter(d -> d.order != null).count(),
                                    decided.stream().filter(d -> d.voucher != null).count()));
                });
        return outcomes;
    }

    private record LocalIssueAudit(
            int ledgerVersion,
            long expectedOrders,
            long orders,
            long fulfilledOrders,
            long ownedVouchers,
            long linkedNotifications,
            long reserves,
            long confirms,
            long localIssues,
            long releases,
            long brokenLinks) {
        boolean complete() {
            return orders == expectedOrders
                    && fulfilledOrders == orders
                    && ownedVouchers == orders
                    && linkedNotifications == orders
                    && brokenLinks == 0
                    && releases == 0
                    && reserves == (ledgerVersion == 1 ? orders : 0)
                    && confirms == reserves
                    && localIssues == (ledgerVersion == 2 ? orders : 0);
        }
    }

    // inspect 的 brokenLinks 已逐单核查流水归属、类型和库存桶。这里补查门店、券和站内通知。
    private LocalIssueAudit localIssueAudit(
            long campaign,
            long expectedOrders,
            com.example.voucherflow.reconciliation.LocalStats stats) {
        return jdbc.queryForObject(
                """
                                SELECT c.local_ledger_version, COUNT(o.id) AS orders_total,
                                       COUNT(CASE WHEN o.status='FULFILLED' AND o.fulfillment_mode='LOCAL' THEN 1 END) AS fulfilled,
                                       COUNT(v.id) AS owned, COUNT(n.id) AS linked
                                FROM campaigns c
                                LEFT JOIN fulfillment_orders o ON o.campaign_id=c.id
                                LEFT JOIN user_vouchers v ON v.order_id=o.id AND v.campaign_id=c.id AND v.user_id=o.user_id
                                    AND v.store_id=c.store_id AND v.expires_at=o.expires_at
                                    AND v.status='UNUSED' AND v.redemption_code IS NOT NULL
                                LEFT JOIN notifications n ON n.order_id=o.id AND n.user_id=o.user_id AND n.voucher_id=v.id
                                    AND n.channel='IN_APP' AND n.content=?
                                WHERE c.id=? GROUP BY c.local_ledger_version
                                """,
                (r, row) ->
                        new LocalIssueAudit(
                                r.getInt("local_ledger_version"),
                                expectedOrders,
                                r.getLong("orders_total"),
                                r.getLong("fulfilled"),
                                r.getLong("owned"),
                                r.getLong("linked"),
                                stats.reserveCount(),
                                stats.confirmCount(),
                                stats.localIssueCount(),
                                stats.releaseCount(),
                                stats.brokenLinks()),
                com.example.voucherflow.notification.NotificationService.ISSUED_CONTENT,
                campaign);
    }

    private InboxAudit inboxAudit(long campaign) {
        return jdbc.queryForObject(
                """
                                SELECT COUNT(*) AS rows_total,
                                       COUNT(CASE WHEN i.status='PENDING' THEN 1 END) AS pending,
                                       (SELECT COUNT(*) FROM claim_inbox_slots s WHERE s.campaign_id=? AND s.occupied=TRUE) AS occupied,
                                       COUNT(CASE WHEN r.claim_id IS NULL THEN 1 END) AS missing_decision
                                FROM claim_inbox i
                                LEFT JOIN claim_results r ON r.claim_id=i.claim_id AND r.campaign_id=i.campaign_id AND r.user_id=i.user_id
                                WHERE i.campaign_id=?
                                """,
                (r, j) ->
                        new InboxAudit(
                                r.getLong("rows_total"),
                                r.getLong("pending"),
                                r.getLong("occupied"),
                                r.getLong("missing_decision")),
                campaign,
                campaign);
    }

    private Map<String, Long> throttleReasons() {
        Map<String, Long> reasons = new TreeMap<>();
        for (var counter : metrics.find("vf.claim.queue.throttled.reason").counters())
            reasons.put(counter.getId().getTag("reason"), (long) counter.count());
        return reasons;
    }

    private Map<String, Long> admissionRejections() {
        Map<String, Long> rejected = new TreeMap<>();
        for (String scope : List.of("claim_user", "claim_campaign")) {
            var counter =
                    metrics.find("voucherflow.admission.requests")
                            .tags("scope", scope, "outcome", "rejected")
                            .counter();
            if (counter != null) rejected.put(scope, (long) counter.count());
        }
        return rejected;
    }

    private static Map<String, Long> counterDeltas(
            Map<String, Long> current, Map<String, Long> previous) {
        current.replaceAll((key, count) -> count - previous.getOrDefault(key, 0L));
        current.values().removeIf(n -> n == 0);
        return current;
    }

    private Sample execute(
            Event e,
            long planned,
            ClientClock clientClock,
            long hot,
            long direct,
            long partner,
            List<Coupon> cards) {
        int sequence =
                sessionReads != null && e.type.equals("queued")
                        ? sessionReads.sequence(clientClock.millis(System.nanoTime()))
                        : 0;
        var sample = execute(e, planned, clientClock, hot, direct, partner, cards, sequence);
        if (sequence != 0 && sample.sentNanos != 0) sessionReads.record(sequence, sample);
        return sample;
    }

    private Sample execute(
            Event e,
            long planned,
            ClientClock clientClock,
            long hot,
            long direct,
            long partner,
            List<Coupon> cards,
            int sequence) {
        long started = 0;
        long sentNanos = 0;
        int i = e.index;
        var account = users.get(i % users.size());
        try {
            long id =
                    switch (e.type) {
                        case "queued" -> hot;
                        case "direct" -> direct;
                        default -> partner;
                    };
            Coupon card = null;
            HttpRequest request;
            if (e.type.equals("read") || e.type.equals("redeem")) {
                int j = i % cards.size();
                card = cards.get(j);
                account = users.get(j);
                request =
                        e.type.equals("read")
                                ? request(account, "/api/me/vouchers/" + card.id, null, Map.of())
                                : request(
                                        clerk,
                                        "/api/clerk/redemptions",
                                        "{\"code\":\"" + card.code + "\"}",
                                        Map.of());
            } else {
                int targetPort = e.type.equals("queued") ? hotPort() : storePort();
                String prefix =
                        e.type.equals("queued") && "nginx".equals(GATEWAY_ENGINE) ? "/hot" : "";
                request =
                        request(
                                targetPort,
                                account,
                                prefix + "/api/campaigns/" + id + "/claim",
                                "",
                                sessionReads == null || !e.type.equals("queued")
                                        ? Map.of()
                                        : Map.of(
                                                "X-VF-Load-Sequence",
                                                sequence == 0
                                                        ? "steady"
                                                        : Integer.toString(sequence)));
            }
            // Diagnostic only. Keep every planned arrival and include client pool wait in
            // end-to-end latency.
            boolean pooled = claimConnections != null && routing != null && e.type.equals("queued");
            if (pooled) claimConnections.acquire();
            Response response;
            try {
                sentNanos = System.nanoTime();
                started = clientClock.millis(sentNanos);
                response = send(request, sentNanos, e);
            } finally {
                if (pooled) claimConnections.release();
            }
            long received = clientClock.millis(response.receivedNanos);
            var data = response.body.path("data");
            boolean valid =
                    response.body.path("code").asString("").equals("OK")
                            && switch (e.type) {
                                case "queued" ->
                                        response.status == 202
                                                && data.hasNonNull("ticket")
                                                && data.hasNonNull("claimId");
                                case "direct" ->
                                        response.status == 201 && data.hasNonNull("voucherId");
                                case "supplier" ->
                                        response.status == 202 && data.hasNonNull("orderId");
                                case "read" ->
                                        response.status == 200
                                                && data.path("id").asLong() == card.id;
                                case "redeem" ->
                                        response.status == 200
                                                && data.hasNonNull("id")
                                                && data.path("voucherId").asLong() == card.id
                                                && !data.path("replayed").asBoolean(true);
                                default -> false;
                            };
            var routeEvidence = routing;
            if (routeEvidence != null && valid && e.type.equals("queued"))
                routeEvidence.receipt(
                        data.path("claimId").asString(null),
                        data.path("statusUrl").asString(null),
                        data.path("resultWaitUrl").asString(null));
            return new Sample(
                    e,
                    account.id,
                    planned,
                    started,
                    received,
                    response.status,
                    valid,
                    response.status + "_" + response.body.path("code").asString("INVALID"),
                    switch (e.type) {
                        case "direct" -> data.path("voucherId").asString(null);
                        case "supplier" -> data.path("orderId").asString(null);
                        case "redeem" -> data.path("id").asString(null);
                        default -> null;
                    },
                    data.path("claimId").asString(null),
                    data.path("ticket").asString(null),
                    data.path("resultWaitUrl").asString(null),
                    response.retrySeconds,
                    sentNanos,
                    response.receivedNanos);
        } catch (Exception ex) {
            long receivedNanos = System.nanoTime();
            return new Sample(
                    e,
                    account.id,
                    planned,
                    started,
                    clientClock.millis(receivedNanos),
                    0,
                    false,
                    INGRESS_DIAGNOSTICS && SQL_INBOX && hotApiPort != 0 && e.type.equals("queued")
                            ? ClientTransportDiagnostics.classify(ex)
                            : ex.getClass().getSimpleName(),
                    null,
                    null,
                    null,
                    null,
                    0,
                    sentNanos,
                    receivedNanos);
        }
    }

    private long verifyTickets(List<Sample> samples, Map<Long, Decision> byUser) throws Exception {
        try (var pool = Executors.newFixedThreadPool(12)) {
            var calls = new ArrayList<Callable<Boolean>>();
            for (Sample s : samples)
                if (s.valid)
                    calls.add(
                            () -> {
                                Decision d = byUser.get(s.user);
                                var reply =
                                        call(
                                                resultPort(),
                                                users.get(s.event.index),
                                                "/api/me/claims/" + s.claimId,
                                                null,
                                                Map.of("X-Claim-Ticket", s.ticket));
                                JsonNode result = reply.body.path("data");
                                if (reply.status != 200
                                        || !"OK".equals(reply.body.path("code").asString(""))
                                        || d == null
                                        || !s.claimId.equals(result.path("claimId").asString("")))
                                    return false;
                                return d.voucher != null
                                        ? d.usableAndOwned
                                                && d.order.equals(
                                                        result.path("orderId").asString(""))
                                                && "FULFILLED"
                                                        .equals(result.path("status").asString(""))
                                                && d.voucher.equals(
                                                        result.path("voucherId").asString(""))
                                        : "REJECTED".equals(result.path("status").asString(""))
                                                && Objects.equals(
                                                        d.rejection,
                                                        result.path("reason").asString(null));
                            });
            long mismatches = 0;
            for (var f : pool.invokeAll(calls)) {
                try {
                    if (!f.get()) mismatches++;
                } catch (ExecutionException ex) {
                    mismatches++;
                }
            }
            return mismatches;
        }
    }

    List<Coupon> seedCards(long campaign, int count) throws Exception {
        try (var pool = Executors.newFixedThreadPool(8)) {
            List<Callable<Object>> tasks = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                long user = users.get(i).id;
                tasks.add(
                        () ->
                                tx.execute(
                                        s ->
                                                claims.createForUserInCurrentTransaction(
                                                        campaign, user)));
            }
            for (var f : pool.invokeAll(tasks)) f.get();
        }
        return jdbc.query(
                "SELECT id,redemption_code FROM user_vouchers WHERE campaign_id=? ORDER BY user_id",
                (r, i) -> new Coupon(r.getLong(1), r.getString(2)),
                campaign);
    }

    long campaign(int stock, String mode, boolean partner) {
        String name = UUID.randomUUID().toString();
        int buckets = partner ? 1 : Integer.getInteger("vf.load.buckets", 8);
        jdbc.update(
                """
                                                INSERT INTO campaigns(name,total_stock,stock_bucket_count,local_ledger_version,status,start_at,end_at,redeem_end_at,
                                                  fulfillment_mode,claim_mode,created_by,store_id,redeemable_item,usage_rules,supplier_id,product_code,contract_version)
                                                SELECT ?,?,?,?,'ACTIVE',NOW()-INTERVAL 1 HOUR,NOW()+INTERVAL 2 HOUR,NOW()+INTERVAL 1 DAY,
                                                       ?,?,id,?,'Coffee','In store',?,?,? FROM users WHERE username='admin-demo'
                                                """,
                name,
                stock,
                buckets,
                !partner && SINGLE_LEDGER ? 2 : 1,
                partner ? "SUPPLIER" : "LOCAL",
                mode,
                testStoreId(),
                partner ? "simulator" : null,
                partner ? "course" : null,
                partner ? "v1" : null);
        long id = count("SELECT id FROM campaigns WHERE name=?", name);
        campaigns.initializeBuckets(id);
        return id;
    }

    long publishQueued(int stock, boolean explicitSql) throws Exception {
        var now = Instant.now();
        var draftBody =
                json.createObjectNode()
                        .put("name", UUID.randomUUID().toString())
                        .put("totalStock", stock)
                        .put("startAt", now.minusSeconds(60).toString())
                        .put("endAt", now.plusSeconds(7200).toString())
                        .put("redeemEndAt", now.plusSeconds(86400).toString())
                        .put("fulfillmentMode", "LOCAL")
                        .put("claimMode", "QUEUED")
                        .put("storeId", testStoreId())
                        .put("redeemableItem", "Coffee")
                        .put("usageRules", "In store");
        if (!DEPLOYED || explicitSql) {
            draftBody.put("claimEngineVersion", 2);
            if (SQL_INBOX) draftBody.put("claimDispatch", "SQL_INBOX");
        }
        var created =
                call(admin, "/api/admin/campaigns", json.writeValueAsString(draftBody), Map.of());
        assertThat(created.status).as("Unit-pool draft: %s", created.body).isEqualTo(201);
        long id = created.body.path("data").path("id").asLong();
        var published = call(admin, "/api/admin/campaigns/" + id + "/publish", "", Map.of());
        assertThat(published.status).as("Unit-pool publish: %s", published.body).isEqualTo(200);
        assertThat(published.body.path("data").path("status").asString()).isEqualTo("ACTIVE");
        assertThat(published.body.path("data").path("claimDispatch").asString())
                .isEqualTo((LEGACY_CHECK ? explicitSql : SQL_INBOX) ? "SQL_INBOX" : "BROKER");
        return id;
    }

    private QueuedFixture queuedCampaign(int stock) throws Exception {
        if (!UNIT_POOL) return new QueuedFixture(campaign(stock, "QUEUED", false), 0, 0);
        long id = publishQueued(stock, false);
        assertThat(count("SELECT claim_engine_version FROM campaigns WHERE id=?", id)).isEqualTo(2);
        long available =
                count(
                        "SELECT COUNT(*) FROM stock_units WHERE campaign_id=? AND is_available=1",
                        id);
        long remaining =
                count(
                        "SELECT COALESCE(SUM(remaining_quota),0) FROM stock_unit_quotas WHERE campaign_id=?",
                        id);
        long capacity = (long) unitPoolTarget * Integer.getInteger("vf.load.buckets", 8);
        if (INTEGRATED)
            assertThat(available)
                    .as("Stock pool readiness before traffic")
                    .isGreaterThanOrEqualTo(
                            Math.min(
                                    stock,
                                    (long) unitPoolLowWater
                                            * Integer.getInteger("vf.load.buckets", 8)));
        assertThat(available).isPositive().isLessThanOrEqualTo(capacity);
        assertThat(remaining + available).isEqualTo(stock);
        assertThat(count("SELECT COUNT(*) FROM fulfillment_orders WHERE campaign_id=?", id))
                .isZero();
        assertThat(count("SELECT COUNT(*) FROM user_vouchers WHERE campaign_id=?", id)).isZero();
        assertThat(count("SELECT COUNT(*) FROM claim_results WHERE campaign_id=?", id)).isZero();
        return new QueuedFixture(id, available, remaining);
    }

    private List<Account> accounts(int size) throws Exception {
        final int batchSize = 500;
        for (int base = 0; base < size; base += batchSize) {
            var names = new Object[Math.min(batchSize, size - base)];
            for (int i = 0; i < names.length; i++) names[i] = "queue-load-" + (base + i);
            var values =
                    String.join(",", Collections.nCopies(names.length, "(?,'fixture','USER')"));
            jdbc.update("INSERT INTO users(username,password_hash,role) VALUES " + values, names);
        }
        var ids =
                jdbc.queryForList(
                        "SELECT id FROM users WHERE username LIKE 'queue-load-%' ORDER BY id",
                        Long.class);
        try (var pool = Executors.newFixedThreadPool(16)) {
            List<Callable<Account>> tasks = new ArrayList<>();
            for (long id : ids) tasks.add(() -> account(id, "queue-" + id, Role.USER, sessions));
            var result = new ArrayList<Account>();
            for (var f : pool.invokeAll(tasks)) result.add(f.get());
            return result;
        }
    }

    private long clerkId() {
        jdbc.update(
                "INSERT INTO users(username,password_hash,role,store_id) VALUES('queue-clerk','fixture','CLERK',?)",
                testStoreId());
        return count("SELECT id FROM users WHERE username=?", "queue-clerk");
    }

    private <S extends Session> Account account(
            long id, String name, Role role, SessionRepository<S> repository) throws Exception {
        var context = SecurityContextHolder.createEmptyContext();
        var principal = new LoginPrincipal(id, name, role, null);
        context.setAuthentication(
                UsernamePasswordAuthenticationToken.authenticated(
                        principal, null, principal.getAuthorities()));
        var session = repository.createSession();
        session.setAttribute(
                HttpSessionSecurityContextRepository.SPRING_SECURITY_CONTEXT_KEY, context);
        repository.save(session);
        String cookie =
                "SESSION="
                        + Base64.getEncoder()
                                .encodeToString(session.getId().getBytes(StandardCharsets.UTF_8));
        var csrf = call(new Account(id, cookie, ""), "/api/auth/csrf", null, Map.of());
        assertThat(csrf.status).isEqualTo(200);
        return new Account(id, cookie, csrf.body.path("data").path("token").asString());
    }

    private Response call(Account a, String path, String body, Map<String, String> headers)
            throws Exception {
        return call(DEPLOYED ? storePort() : port, a, path, body, headers);
    }

    Response call(int targetPort, Account a, String path, String body, Map<String, String> headers)
            throws Exception {
        return send(request(targetPort, a, path, body, headers));
    }

    int hotPort() {
        return hotApiPort == 0 ? port : hotApiPort;
    }

    private int resultPort() {
        return resultApiPort == 0 ? hotPort() : resultApiPort;
    }

    int storePort() {
        return storeApiPort == 0 ? port : storeApiPort;
    }

    private int claimTargetPort() {
        return switch (ENTRY) {
            case "gateway" -> gatewayPort;
            case "single" -> storeApiPort;
            default -> hotPort();
        };
    }

    private HttpRequest request(Account a, String path, String body, Map<String, String> headers) {
        return request(storePort(), a, path, body, headers);
    }

    HttpRequest request(
            int targetPort, Account a, String path, String body, Map<String, String> headers) {
        if (gatewayPort != 0 && (path.startsWith("/api/") || path.startsWith("/hot/"))) {
            if ("gateway".equals(ENTRY)) targetPort = gatewayPort;
            else if ("single".equals(ENTRY)) targetPort = storeApiPort;
        }
        var req =
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + targetPort + path))
                        .header("Cookie", a.cookie)
                        .timeout(Duration.ofSeconds(12));
        headers.forEach(req::header);
        if (body != null)
            req.header("X-CSRF-TOKEN", a.csrf)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body));
        return req.build();
    }

    private Response send(HttpRequest request) throws Exception {
        return send(request, System.nanoTime(), null);
    }

    private Response send(HttpRequest request, long sentNanos, Event event) throws Exception {
        var transport = activeTransport;
        String path = request.uri().getPath();
        boolean routedResult = !ENTRY.isEmpty() && path.contains("/me/claims/");
        if (gatewayClient != null && request.uri().getPort() == gatewayPort) {
            boolean measuredClaim =
                    NEW_CLAIMS_PER_SECOND >= 0
                            && routing != null
                            && event != null
                            && event.type.equals("queued");
            var result =
                    measuredClaim
                            ? gatewayClient.sendClaim(
                                    request,
                                    RoutingEvidence.fresh(event.index, NEW_CLAIMS_PER_SECOND))
                            : gatewayClient.send(request, routedResult);
            long received = System.nanoTime();
            var evidence = routing;
            if (evidence != null)
                evidence.record(event, request, result.headers(), result.sent(), result.received());
            if (result.status() == 0)
                throw new java.io.IOException("Gateway client request failed");
            var data =
                    event != null && !event.type.equals("queued")
                            ? result.storeBody(json)
                            : result.body().length == 0
                                    ? json.createObjectNode()
                                    : json.readTree(result.body());
            return new Response(
                    result.status(),
                    data,
                    result.headers().firstValueAsLong("Retry-After").orElse(1),
                    received);
        }
        var exchange =
                transport != null
                                && request.uri().getPort() == claimTargetPort()
                                && (routedResult
                                        || (ENTRY.isEmpty()
                                                ? path.startsWith("/api/")
                                                : event != null && event.type().equals("queued")))
                        ? transport.begin(request.method(), sentNanos)
                        : null;
        HttpResponse<String> reply;
        long receivedNanos;
        try {
            var client =
                    (routedResult || request.uri().getPort() == resultPort())
                                    && request.method().equals("GET")
                            ? resultHttp
                            : http;
            reply =
                    client.send(
                            request,
                            exchange == null ? HttpResponse.BodyHandlers.ofString() : exchange);
            receivedNanos = System.nanoTime();
        } catch (Exception failure) {
            if (exchange != null) exchange.finish(System.nanoTime(), failure);
            throw failure;
        }
        if (exchange != null) exchange.finish(receivedNanos, null);
        var evidence = routing;
        if (evidence != null) evidence.record(event, request, reply.headers(), 0, 0);
        var body = reply.body().isEmpty() ? json.createObjectNode() : json.readTree(reply.body());
        return new Response(
                reply.statusCode(),
                body,
                reply.headers().firstValueAsLong("Retry-After").orElse(1),
                receivedNanos);
    }

    private HttpServer startSupplier() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/supplier/fulfillments",
                exchange -> {
                    try (exchange) {
                        SupplierProtocol.Result result;
                        if (exchange.getRequestMethod().equals("POST")) {
                            var request =
                                    json.readValue(
                                            exchange.getRequestBody(),
                                            SupplierProtocol.IssueRequest.class);
                            result =
                                    remote.computeIfAbsent(
                                            request.requestNo(),
                                            k ->
                                                    new SupplierProtocol.Result(
                                                            k,
                                                            request.productCode(),
                                                            request.subjectRef(),
                                                            "SUCCEEDED",
                                                            1L,
                                                            "bench-" + k));
                        } else {
                            var path = exchange.getRequestURI().getPath();
                            var requestNo = path.substring(path.lastIndexOf('/') + 1);
                            result = remote.get(requestNo);
                            if (result == null)
                                result =
                                        new SupplierProtocol.Result(
                                                requestNo, null, null, "NOT_FOUND", null, null);
                        }
                        byte[] data = json.writeValueAsBytes(result);
                        exchange.sendResponseHeaders(200, data.length);
                        exchange.getResponseBody().write(data);
                    }
                });
        server.start();
        supplier.setBaseUrl("http://127.0.0.1:" + server.getAddress().getPort());
        return server;
    }

    private Map<Long, String> facts(String sql, long campaign) {
        Map<Long, String> result = new HashMap<>();
        jdbc.query(
                sql,
                rs -> {
                    result.put(rs.getLong(1), rs.getString(2));
                },
                campaign);
        return result;
    }

    private long count(String sql, Object id) {
        return jdbc.queryForObject(sql, Long.class, id);
    }

    private static long p95(List<Long> samples) {
        if (samples.isEmpty()) return -1;
        var sorted = new ArrayList<>(samples);
        Collections.sort(sorted);
        return sorted.get((int) Math.ceil(sorted.size() * 0.95) - 1);
    }
}

package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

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

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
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
import com.sun.net.httpserver.HttpServer;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.encoder.PatternLayoutEncoder;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.FileAppender;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.cumulative.CumulativeTimer;
import io.micrometer.core.instrument.distribution.DistributionStatisticConfig;
import io.micrometer.core.instrument.distribution.pause.PauseDetector;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Testcontainers
@Import({QueuedClaimLoadCheck.StageRegistry.class, ApiLeaseProbe.class})
class QueuedClaimLoadCheck extends MySqlIntegrationTest {
        static final boolean DOCKER_PEERS = Boolean.getBoolean("vf.load.dockerPeers");

        @Container
        static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7.4.2-alpine").withExposedPorts(6379);

        static final IsolatedRocketMq MQ = new IsolatedRocketMq(DOCKER_PEERS);
        static final String WORKER_JAR = System.getProperty("vf.load.workerJar");
        static final int WORKER_RATE = Integer.getInteger("vf.load.workerRate", 80);
        static final int WORKER_COUNT = Integer.getInteger("vf.load.workers", 1);
        static final int WORKER_POOL_SIZE = Integer.getInteger("vf.load.workerPoolSize", 6);
        static final int HOT_API_POOL_SIZE = Integer.getInteger("vf.load.hotApiPoolSize", 0);
        static final int RESULT_API_CONNECTIONS = Integer.getInteger("vf.load.resultApiConnections", 0);
        static final int HOT_API_PROCESSORS = Integer.getInteger("vf.load.hotApiProcessors", 0);
        static final boolean SEPARATE_STORE_API = Boolean.getBoolean("vf.load.separateStoreApi");
        static final int API_CONNECTIONS = Integer.getInteger("spring.datasource.hikari.maximum-pool-size", 16);
        static final int WORKER_BATCH_SIZE = Integer.getInteger("vf.load.workerBatchSize", 1);
        static final boolean BUCKET_GROUPS = Boolean.getBoolean("vf.load.bucketGroups");
        static final boolean SINGLE_LEDGER = Boolean.getBoolean("vf.load.singleLedger");
        static final boolean UNIT_POOL = Boolean.getBoolean("vf.load.unitPool");
        static final boolean SQL_INBOX = Boolean.getBoolean("vf.load.sqlInbox");
        static final int INBOX_ADMISSION_BATCH_SIZE = Integer.getInteger("voucherflow.messaging.inbox-admission-batch-size", 16);
        static final int INBOX_ADMISSION_BATCH_WINDOW_MS = Integer.getInteger("voucherflow.messaging.inbox-admission-batch-window-ms", 5);
        static final boolean WAIT_FOR_RESULT = Boolean.getBoolean("vf.load.waitForResult");
        static final boolean INCLUDE_VOUCHER = Boolean.getBoolean("vf.load.includeVoucher");
        static final boolean WARMUP_RESULTS = Boolean.getBoolean("vf.load.warmupResults");
        static final boolean LIVE_POLL = WAIT_FOR_RESULT || INCLUDE_VOUCHER || WARMUP_RESULTS || Boolean.getBoolean("vf.load.poll");
        static final boolean WORKER_DIAGNOSTICS = Boolean.getBoolean("vf.load.workerDiagnostics");
        static final boolean INGRESS_DIAGNOSTICS = WORKER_DIAGNOSTICS || Boolean.getBoolean("vf.load.ingressDiagnostics");
        static final boolean CONNECTION_ATTRIBUTION = Boolean.getBoolean("vf.load.connectionAttribution");
        private static final int PEER_HTTP_PORT = 8080;
        private static final String PEER_JAR = "/tmp/voucherflow.jar";
        private static final String PEER_PROBE = "/tmp/voucherflow-worker-probe.jar";
        static final String COMMIT_LOGGER = "vf.load.claimCommit";
        static final String INGRESS_LOGGER = "vf.load.claimIngress";
        static final String DELIVERY_LOGGER = "vf.load.claimDelivery";
        static final String TICKET_KEY = "bench-only-ticket-key-32-bytes-or-longer";
        static final List<String> QUEUE_STAGES = List.of("admission", "reserve", "broker.ack", "confirm");
        static final List<String> THROTTLE_REASONS = List.of("global-full", "campaign-share", "campaign-age",
                        "feedback-global", "feedback-share");

        @DynamicPropertySource
        static void properties(DynamicPropertyRegistry p) {
                if (UNIT_POOL) MQ.startWithTopics(RocketMqRuntime.TOPIC, RocketMqRuntime.UNIT_POOL_TOPIC);
                else MQ.start();
                p.add("voucherflow.messaging.endpoints", MQ::endpoint);
                p.add("voucherflow.messaging.enabled", () -> true);
                p.add("voucherflow.messaging.consumer-enabled", () -> !SQL_INBOX && WORKER_JAR == null);
                p.add("voucherflow.messaging.inbox-worker-enabled", () -> SQL_INBOX && WORKER_JAR == null);
                p.add("voucherflow.messaging.inbox-producer-enabled", () -> SQL_INBOX && HOT_API_POOL_SIZE == 0);
                if (HOT_API_POOL_SIZE > 0 || SQL_INBOX) p.add("voucherflow.messaging.producer-enabled", () -> false);
                if (UNIT_POOL) {
                        p.add("voucherflow.messaging.unit-pool-producer-enabled", () -> true);
                        p.add("voucherflow.inventory.unit-pool-publication-enabled", () -> true);
                        if (WORKER_JAR == null) p.add("voucherflow.messaging.worker-engine", () -> "UNIT_POOL");
                        p.add("voucherflow.inventory.local-buckets", () -> Integer.getInteger("vf.load.buckets", 8));
                }
                p.add("voucherflow.messaging.worker-rate", () -> WORKER_RATE);
                p.add("voucherflow.messaging.worker-batch-size", () -> WORKER_BATCH_SIZE);
                if ("enforce".equalsIgnoreCase(System.getProperty("voucherflow.messaging.feedback.mode"))) {
                        // All fixture campaigns are created in this run's new database.
                        p.add("voucherflow.messaging.feedback.campaigns", () ->
                                java.util.stream.IntStream.rangeClosed(1, 256).mapToObj(Integer::toString)
                                        .collect(java.util.stream.Collectors.joining(",")));
                }
                p.add("voucherflow.messaging.worker-bucket-groups", () -> BUCKET_GROUPS);
                p.add(
                                "voucherflow.session-store",
                                QueuedClaimLoadCheck::sessionStore);
                p.add("voucherflow.messaging.ticket-secret", () -> TICKET_KEY);
                p.add("voucherflow.messaging.result-wait-enabled", () -> WAIT_FOR_RESULT && !SEPARATE_STORE_API);
                if (RESULT_API_CONNECTIONS > 0) p.add("voucherflow.messaging.result-wait-subscribe-enabled", () -> false);
                p.add("spring.data.redis.host", REDIS::getHost);
                p.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
                p.add("voucherflow.rate-limit.enabled", () -> true);
                p.add("voucherflow.rate-limit.queued-rate", () -> Integer.getInteger("vf.load.queuedRate", 1000));
                p.add("voucherflow.rate-limit.queued-burst", () -> Integer.getInteger("vf.load.queuedBurst", 1000));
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

        @Autowired
        SessionRepository<?> sessions;
        @Autowired
        org.testcontainers.mysql.MySQLContainer database;
        @Autowired
        ObjectMapper json;
        @Autowired
        io.micrometer.core.instrument.MeterRegistry metrics;
        @Autowired
        StageRegistry stageRegistry;
        @Autowired
        StringRedisTemplate redis;
        @Autowired
        CampaignMapper campaigns;
        @Autowired
        ClaimService claims;
        @Autowired
        TransactionTemplate tx;
        @Autowired
        LocalReconciliationService accounting;
        @Autowired
        FulfillmentProperties supplier;
        @Autowired
        ClaimQueueProperties queueProperties;
        @Autowired
        ClaimFeedbackProperties feedbackProperties;
        @Autowired
        RateLimitProperties rateLimitProperties;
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

        record Account(long id, String cookie, String csrf) {
        }

        record Coupon(long id, String code) {
        }

        record QueuedFixture(long campaignId, long initialUnits, long initialQuota) {}

        record Event(String type, int index, long offset) {
        }

        record Response(int status, JsonNode body, long retrySeconds, long receivedNanos) {
        }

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
                        long receivedNanos) {
        }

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
                        String redemptionCode) {
        }

        record StageTiming(int count, Double p95Ms, Double p99Ms) {}

        record HotApiMetrics(Map<String, Integer> stageCounts, double brokerAckTotalMs, long statusOrigins,
                        long statusHits, Map<String, Long> throttles, Map<String, Long> admissionRejections) {}

        record MeterTotal(long count, double total) {
                MeterTotal minus(MeterTotal before) {
                        return before == null ? this : new MeterTotal(count - before.count, total - before.total);
                }
        }

        record VoucherResultMetrics(MeterTotal batchRows, MeterTotal originTimeMs) {
                VoucherResultMetrics minus(VoucherResultMetrics before) {
                        return new VoucherResultMetrics(batchRows == null ? null : batchRows.minus(before.batchRows),
                                        originTimeMs == null ? null : originTimeMs.minus(before.originTimeMs));
                }
        }

        record InboxAdmissionMetrics(MeterTotal batchRows, MeterTotal queueTimeMs, MeterTotal commitTimeMs) {
                InboxAdmissionMetrics minus(InboxAdmissionMetrics before) {
                        return new InboxAdmissionMetrics(batchRows == null ? null : batchRows.minus(before.batchRows),
                                        queueTimeMs == null ? null : queueTimeMs.minus(before.queueTimeMs),
                                        commitTimeMs == null ? null : commitTimeMs.minus(before.commitTimeMs));
                }
        }

        record PendingSample(long sampledMs, long pending, long oldestAgeMs) {}

        record InboxAudit(long rows, long pending, long occupied, long missingDecision) {}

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
                final ConcurrentLinkedQueue<CommitClockEvidence.Sample> redisClock = new ConcurrentLinkedQueue<>();
                final ConcurrentLinkedQueue<CommitClockEvidence.Sample> hostClock = new ConcurrentLinkedQueue<>();

                RoundCalibration(ClientClock clock) {
                        this.clock = clock;
                }

                void sample(CommitClockEvidence.Phase phase) {
                        long before = clock.epochNanos(System.nanoTime());
                        long source = TimeUnit.MILLISECONDS.toMicros(System.currentTimeMillis());
                        long after = clock.epochNanos(System.nanoTime());
                        var sample = CommitClockEvidence.Sample.of(phase, before, after, source);
                        // System.currentTimeMillis() may round the source time down by one millisecond.
                        hostClock.add(new CommitClockEvidence.Sample(phase, sample.lowerOffsetMs() - 1, sample.upperOffsetMs()));
                        before = clock.epochNanos(System.nanoTime());
                        try {
                                Long redisMicros = redis.execute((org.springframework.data.redis.core.RedisCallback<Long>)
                                                connection -> connection.serverCommands().time(TimeUnit.MICROSECONDS));
                                after = clock.epochNanos(System.nanoTime());
                                if (redisMicros != null && after - before <= TimeUnit.MILLISECONDS.toNanos(50)) {
                                        redisClock.add(CommitClockEvidence.Sample.of(phase, before, after, redisMicros));
                                }
                        } catch (org.springframework.dao.DataAccessException ex) {
                                // Missing calibration phases invalidate the round rather than substituting a zero offset.
                        }
                }

                CommitClockEvidence.Bounds database() {
                        return CommitClockEvidence.summarize("docker-redis-time", new ArrayList<>(redisClock));
                }

                CommitClockEvidence.Bounds commit(CommitClockEvidence.Bounds database) {
                        return DOCKER_PEERS ? database : CommitClockEvidence.summarize("client-host", new ArrayList<>(hostClock));
                }
        }

        record ThroughputSegment(int second, int durationSeconds, long sent, long accepted, long committed,
                        long outstandingAtStart, long outstandingAtEnd, long peakSampledPending,
                        long maxSampledOldestAgeMs) {}

        record Visible(long observedNanos, String status, String order, String voucher, String rejection) {
                boolean matches(Decision decision) {
                        return decision != null && (decision.voucher != null
                                        ? "FULFILLED".equals(status) && decision.usableAndOwned
                                                        && Objects.equals(decision.order, order) && decision.voucher.equals(voucher)
                                        : "REJECTED".equals(status) && Objects.equals(decision.rejection, rejection));
                }
        }

        record DetailObservation(Long observedNanos, String outcome, String order, String voucher, String campaignId,
                        String store, String state, String expiresAt, String redemptionCode) {
                static DetailObservation read(long observedNanos, String outcome, JsonNode data) {
                        return new DetailObservation(observedNanos, outcome, data.path("orderId").asString(null),
                                        data.path("id").asString(null), data.path("campaignId").asString(null),
                                        data.path("storeId").asString(null), data.path("status").asString(null),
                                        data.path("expiresAt").asString(""), data.path("redemptionCode").asString(null));
                }

                String verify(Decision decision, long campaign, long observedMs) {
                        if (!"DETAIL_RECEIVED".equals(outcome)) return outcome;
                        if (decision == null || !decision.usableAndOwned || !Objects.equals(order, decision.order)
                                        || !Objects.equals(voucher, decision.voucher) || !Long.toString(campaign).equals(campaignId)
                                        || !Objects.equals(store, decision.storeId) || !"UNUSED".equals(state)
                                        || redemptionCode == null || redemptionCode.isBlank()
                                        || !redemptionCode.equals(decision.redemptionCode)) return "DETAIL_MISMATCH";
                        try {
                                long expiry = Instant.parse(expiresAt).toEpochMilli();
                                return expiry == decision.expiresMs && expiry > observedMs ? "DETAIL_VERIFIED" : "DETAIL_MISMATCH";
                        } catch (java.time.format.DateTimeParseException ex) {
                                return "DETAIL_MISMATCH";
                        }
                }
        }

        /** 每次受理后独立等待结果并读取本人券详情，领取的在途名额不被占用。 */
        final class LivePolls implements AutoCloseable {
                final java.util.concurrent.ExecutorService clients = Executors.newVirtualThreadPerTaskExecutor();
                final Map<Long, Visible> terminal = new ConcurrentHashMap<>();
                final Map<Long, DetailObservation> details = new ConcurrentHashMap<>();
                final Map<String, Long> outcomes = new ConcurrentHashMap<>();
                final Map<Long, Long> requestsBySecond = new ConcurrentHashMap<>();
                final Map<Long, Integer> requestsByUser = new ConcurrentHashMap<>();
                final ConcurrentLinkedQueue<Long> durations = new ConcurrentLinkedQueue<>();
                final java.util.concurrent.atomic.LongAdder detailRequests = new java.util.concurrent.atomic.LongAdder();
                final long startNanos;
                final long deadlineNanos;

                LivePolls(long startNanos, long deadlineNanos) {
                        this.startNanos = startNanos;
                        this.deadlineNanos = deadlineNanos;
                }

                void onReceipt(Sample sample) {
                        if (LIVE_POLL && sample.valid && sample.event.type.equals("queued"))
                                clients.execute(() -> poll(sample));
                }

                void poll(Sample sample) {
                        String statusUrl = "/api/me/claims/" + sample.claimId;
                        if (WAIT_FOR_RESULT && !Objects.equals(sample.waitUrl, statusUrl + "/wait")) {
                                outcomes.merge("WAIT_URL_MISMATCH", 1L, Long::sum);
                                return;
                        }
                        if (WAIT_FOR_RESULT) statusUrl = sample.waitUrl;
                        if (INCLUDE_VOUCHER) statusUrl += "?includeVoucher=true";
                        long delaySeconds = WAIT_FOR_RESULT ? 0 : Math.max(1L, sample.retrySeconds);
                        try {
                                while (true) {
                                        if (deadlineNanos - System.nanoTime() <= TimeUnit.SECONDS.toNanos(delaySeconds))
                                                return;
                                        if (delaySeconds > 0) TimeUnit.SECONDS.sleep(delaySeconds);
                                        long started = System.nanoTime();
                                        if (started >= deadlineNanos)
                                                return;
                                        requestsBySecond.merge(TimeUnit.NANOSECONDS.toSeconds(started - startNanos), 1L, Long::sum);
                                        requestsByUser.merge(sample.user, 1, Integer::sum);
                                        Response reply;
                                        try {
                                                reply = call(resultPort(), users.get(sample.event.index), statusUrl,
                                                                null, Map.of("X-Claim-Ticket", sample.ticket));
                                        } catch (InterruptedException ex) {
                                                throw ex;
                                        } catch (Exception ex) {
                                                durations.add(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
                                                outcomes.merge("ERROR_" + ex.getClass().getSimpleName(), 1L, Long::sum);
                                                delaySeconds = 1;
                                                continue;
                                        }
                                        durations.add(TimeUnit.NANOSECONDS.toMillis(reply.receivedNanos - started));
                                        var data = reply.body.path("data");
                                        boolean matches = reply.status == 200 && reply.body.path("code").asString("").equals("OK")
                                                        && data.path("claimId").asString("").equals(sample.claimId);
                                        String status = matches ? data.path("status").asString("INVALID") : "ERROR_" + reply.status;
                                        outcomes.merge(status, 1L, Long::sum);
                                        if (status.equals("FULFILLED") || status.equals("REJECTED")) {
                                                var observed = new Visible(reply.receivedNanos, status, data.path("orderId").asString(null),
                                                                data.path("voucherId").asString(null), data.path("reason").asString(null));
                                                terminal.put(sample.user, observed);
                                                if (status.equals("FULFILLED")) {
                                                        var voucher = data.path("voucher");
                                                        var detail = INCLUDE_VOUCHER
                                                                        ? DetailObservation.read(reply.receivedNanos, voucher.isObject()
                                                                                        ? "DETAIL_RECEIVED" : "DETAIL_MISSING_FROM_RESULT", voucher)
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

                private DetailObservation fetchDetail(Sample sample, Visible visible) throws InterruptedException {
                        if (visible.voucher == null || !visible.voucher.matches("[0-9]+"))
                                return new DetailObservation(null, "DETAIL_MISMATCH", null, null, null, null, null, null, null);
                        try {
                                detailRequests.increment();
                                var reply = call(resultPort(), users.get(sample.event.index), "/api/me/vouchers/" + visible.voucher,
                                                null, Map.of());
                                var data = reply.body.path("data");
                                String result = reply.status == 200 && "OK".equals(reply.body.path("code").asString(""))
                                                ? "DETAIL_RECEIVED" : "DETAIL_HTTP_" + reply.status;
                                return DetailObservation.read(reply.receivedNanos, result, data);
                        } catch (InterruptedException ex) {
                                throw ex;
                        } catch (Exception ex) {
                                return new DetailObservation(null, "DETAIL_" + ex.getClass().getSimpleName(),
                                                null, null, null, null, null, null, null);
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
                protected Timer newTimer(Meter.Id id, DistributionStatisticConfig config, PauseDetector detector) {
                        var samples = stages.get(id.getName());
                        if (samples == null)
                                return super.newTimer(id, config, detector);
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
                        stages.forEach((name, samples) -> {
                                var sorted = samples.stream().sorted().toList();
                                String stage = name.substring("vf.claim.queue.".length(), name.length() - ".time".length());
                                result.put(stage, new StageTiming(sorted.size(), quantileMs(sorted, .95), quantileMs(sorted, .99)));
                        });
                        return result;
                }

                private static Double quantileMs(List<Long> sortedNanos, double fraction) {
                        if (sortedNanos.isEmpty())
                                return null;
                        return sortedNanos.get((int) Math.ceil(sortedNanos.size() * fraction) - 1) / 1_000_000.0;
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

        private boolean storeWriteIsolation() {
                return SEPARATE_STORE_API ? Boolean.getBoolean("voucherflow.write-isolation.enabled") : writeIsolationEnabled;
        }

        @Test
        void measure() throws Exception {
                var scenarios = List.of(System.getProperty("vf.load.scenarios", "burst,soldout,mixed").split(","));
                assertThat(scenarios).allMatch(Set.of("burst", "soldout", "mixed", "overload")::contains);
                int rounds = Integer.getInteger("vf.load.rounds", 3);
                if (Boolean.getBoolean("vf.load.lockSamples")) {
                        // Grant the benchmark account visibility into locks on this disposable MySQL instance.
                        try (var conn = java.sql.DriverManager.getConnection(
                                database.getJdbcUrl(), "root", database.getPassword());
                                var grant = conn.createStatement()) {
                                grant.execute("GRANT SELECT ON performance_schema.* TO 'vf_test'@'%'");
                                grant.execute("GRANT PROCESS ON *.* TO 'vf_test'@'%'");
                        }
                        // MySQL applies static global privileges at login. Reconnect before fixture creation and preheat.
                        jdbc.getDataSource().unwrap(com.zaxxer.hikari.HikariDataSource.class)
                                .getHikariPoolMXBean().softEvictConnections();
                        jdbc.queryForObject("SELECT COUNT(*) FROM information_schema.innodb_trx", Long.class);
                }
                assertThat(WORKER_COUNT).isPositive();
                assertThat(WORKER_POOL_SIZE).isPositive();
                if (SQL_INBOX) assertThat(UNIT_POOL).as("SQL inbox uses queued local unit-pool campaigns").isTrue();
                if (WORKER_JAR == null)
                        assertThat(WORKER_COUNT).as("Multiple workers require vf.load.workerJar").isOne();
                if (DOCKER_PEERS) {
                        assertThat(WORKER_JAR).as("Docker peers require vf.load.workerJar").isNotNull();
                        assertThat(HOT_API_POOL_SIZE).as("Docker peers require a hot API on the same bridge").isPositive();
                }
                if (WORKER_DIAGNOSTICS)
                        assertThat(WORKER_JAR).as("Worker diagnostics require vf.load.workerJar").isNotNull();
                if (CONNECTION_ATTRIBUTION)
                        assertThat(WORKER_DIAGNOSTICS).as("Connection attribution requires vf.load.workerDiagnostics").isTrue();
                assertThat(HOT_API_POOL_SIZE).as("Hot API connection budget").isNotNegative();
                assertThat(RESULT_API_CONNECTIONS).as("Result API connection budget").isNotNegative();
                if (RESULT_API_CONNECTIONS > 0)
                        assertThat(RESULT_API_CONNECTIONS).as("Result API budget leaves a connection for the hot POST API")
                                        .isLessThan(HOT_API_POOL_SIZE);
                if (HOT_API_POOL_SIZE > 0) {
                        assertThat(WORKER_JAR).as("An isolated hot API requires vf.load.workerJar").isNotNull();
                        assertThat(sessionStore()).as("An isolated hot API shares Redis sessions with the store API").isEqualTo("redis");
                }
                if (SEPARATE_STORE_API) {
                        assertThat(HOT_API_POOL_SIZE).as("The split store benchmark requires an independent hot API").isPositive();
                        assertThat(CONNECTION_ATTRIBUTION).as("The fixture JVM cannot attribute store API connection acquisitions").isFalse();
                        int minimumStoreConnections = storeWriteIsolation() ? reservedRedemptionConnections + 1 : 1;
                        assertThat(API_CONNECTIONS - 1).as("Store API connection budget after reserving one fixture connection")
                                        .isGreaterThanOrEqualTo(minimumStoreConnections);
                }
                int count = Math.max(
                                burstRate * burstSeconds * (scenarios.contains("overload") ? 2 : 1),
                                scenarios.contains("mixed") || scenarios.contains("overload") ? 30 * mixedSeconds : 1);
                users = accounts(count);
                clerk = account(clerkId(), "queue-clerk", Role.CLERK, sessions);
                if (UNIT_POOL || HOT_API_POOL_SIZE > 0) admin = account(count("SELECT id FROM users WHERE username=?", "admin-demo"),
                                "admin-demo", Role.ADMIN, sessions);
                var environment = benchmarkEnvironment();
                var server = startSupplier();
                var reports = new ArrayList<Map<String, Object>>();
                String artifactHash = null;
                if (WORKER_JAR != null) {
                        var digest = java.security.MessageDigest.getInstance("SHA-256");
                        try (var stream = new java.security.DigestInputStream(Files.newInputStream(Path.of(WORKER_JAR)), digest)) {
                                stream.transferTo(java.io.OutputStream.nullOutputStream());
                        }
                        artifactHash = java.util.HexFormat.of().formatHex(digest.digest());
                }
                Path root = Path.of("").toAbsolutePath().normalize();
                Path report = root.resolve(System.getProperty("vf.load.output", "target/queued-claim-load.json"))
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
                        workerLogs.add(report.resolveSibling(WORKER_JAR == null ? "queued-embedded-commit.log"
                                        : WORKER_COUNT == 1 ? "queued-worker.log" : "queued-worker-" + (i + 1) + ".log"));
                try (var mysqlBridge = DOCKER_PEERS ? MQ.attachPeerService(database, "claim-mysql") : null;
                                var redisBridge = DOCKER_PEERS ? MQ.attachPeerService(REDIS, "claim-redis") : null;
                                var probe = WORKER_DIAGNOSTICS ? QueuedWorkerDiagnostics.prepare(report.getParent()) : null;
                                var commitCapture = WORKER_JAR == null ? captureTrace(COMMIT_LOGGER, workerLogs.getFirst()) : null;
                                var ingressCapture = INGRESS_DIAGNOSTICS && HOT_API_POOL_SIZE == 0 ? captureTrace(INGRESS_LOGGER, ingressLog) : null) {
                    Peer hotApi = null;
                    try {
                        if (WORKER_JAR != null) {
                                for (Path log : workerLogs)
                                        peers.add(startWorker(log, probe));
                                if (!DOCKER_PEERS) awaitWorkerStartup(peers, workerLogs);
                        }
                        if (HOT_API_POOL_SIZE > 0) {
                                hotApi = startHotApi(hotApiLog, false);
                                peers.add(hotApi);
                                hotApiPort = DOCKER_PEERS ? hotApi.container().getMappedPort(PEER_HTTP_PORT)
                                                : awaitApiPort(hotApi, hotApiLog);
                                double measuredPool = hotApiMeter("jdbc.connections.max", null, "VALUE");
                                assertThat(measuredPool).as("Hot POST API connection pool limit")
                                                .isEqualTo(HOT_API_POOL_SIZE - RESULT_API_CONNECTIONS);
                                environment.put("hotApiGeneralConnections", (int) measuredPool);
                        }
                        if (RESULT_API_CONNECTIONS > 0) {
                                var resultApi = startHotApi(resultApiLog, true);
                                peers.add(resultApi);
                                resultApiPort = DOCKER_PEERS ? resultApi.container().getMappedPort(PEER_HTTP_PORT)
                                                : awaitApiPort(resultApi, resultApiLog);
                                double measuredPool = meterStatistic(apiMeter(resultApiPort, "jdbc.connections.max", null), "VALUE");
                                assertThat(measuredPool).as("Result API connection pool limit").isEqualTo(RESULT_API_CONNECTIONS);
                                environment.put("resultApiGeneralConnections", (int) measuredPool);
                        }
                        if (SEPARATE_STORE_API) {
                                var storeApi = startStoreApi(storeApiLog, server.getAddress().getPort());
                                peers.add(storeApi);
                                storeApiPort = awaitApiPort(storeApi, storeApiLog);
                                int reserved = storeWriteIsolation() ? reservedRedemptionConnections : 0;
                                double measuredPool = meterStatistic(apiMeter(storeApiPort, "jdbc.connections.max", null), "VALUE");
                                assertThat(measuredPool).as("Store API general connection pool limit")
                                                .isEqualTo(API_CONNECTIONS - 1 - reserved);
                                environment.put("apiGeneralConnections", (int) measuredPool);
                                environment.put("apiRedemptionConnections", reserved);
                        }
                        System.out.printf("Warming up %d worker(s)%n", WORKER_COUNT);
                        var preheat = warmup(hotApi, hotApiLog);
                        for (String scenario : scenarios) {
                                for (int i = 0; i < rounds; i++) {
                                        System.out.printf("Measuring %s %d%n", scenario, i + 1);
                                        var result = round(scenario, i + 1, workerLogs, report);
                                        result.put("environment", environment);
                                        result.put("warmup", preheat);
                                        result.put("workerJarSha256", artifactHash);
                                        if (hotApi != null) result.put("hotApiLog", hotApiLog.getFileName().toString());
                                        if (RESULT_API_CONNECTIONS > 0) result.put("resultApiLog", resultApiLog.getFileName().toString());
                                        if (SEPARATE_STORE_API) result.put("storeApiLog", storeApiLog.getFileName().toString());
                                        if (INGRESS_DIAGNOSTICS) result.put("traceLogs", Map.of(
                                                        "ingress", (hotApi == null ? ingressLog : hotApiLog).getFileName().toString(),
                                                        "worker", WORKER_DIAGNOSTICS
                                                                ? workerLogs.stream().map(p -> p.getFileName().toString()).toList()
                                                                : List.of()));
                                        reports.add(result);
                                        Files.writeString(
                                                        report,
                                                        json.writerWithDefaultPrettyPrinter()
                                                                        .writeValueAsString(reports));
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
                    }
                } finally {
                        server.stop(0);
                        http.close();
                }
                assertThat(reports).allMatch(r -> Boolean.TRUE.equals(r.get("consistent")));
                if (Boolean.getBoolean("vf.load.strict")) {
                        assertThat(reports).allMatch(r -> Boolean.TRUE.equals(r.get("targetMet")));
                }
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
                environment.put("mysqlDurability", jdbc.queryForMap("""
                                SELECT VERSION() AS version,
                                       @@GLOBAL.innodb_flush_log_at_trx_commit AS innodbFlushLogAtTrxCommit,
                                       @@GLOBAL.innodb_flush_method AS innodbFlushMethod,
                                       @@GLOBAL.log_bin AS binaryLogEnabled,
                                       @@GLOBAL.sync_binlog AS syncBinlog
                                """));
                environment.put("apiGeneralConnections", apiPool.getMaximumPoolSize());
                environment.put("apiRedemptionConnections", redemptionConnections);
                environment.put("hotApiConnections", HOT_API_POOL_SIZE);
                environment.put("resultApiLayout", RESULT_API_CONNECTIONS > 0 ? "separate-result-api" : "shared-with-hot-api");
                if (RESULT_API_CONNECTIONS > 0)
                        environment.put("resultApiPlacement", DOCKER_PEERS ? "isolated-docker-bridge" : "benchmark-host-native-jvm");
                environment.put("loadLayout", SEPARATE_STORE_API ? "driver-and-store-api-separate" : "driver-and-store-api-shared-jvm");
                if (SEPARATE_STORE_API) {
                        environment.put("driverFixtureConnections", apiPool.getMaximumPoolSize());
                        environment.put("storeApiPlacement", "benchmark-host-native-jvm");
                        environment.put("driverAndStoreCpuAllocation", "shared-host-without-affinity");
                }
                environment.put("apiLayout", HOT_API_POOL_SIZE == 0 ? "shared-hot-and-store-jvm" : "separate-hot-and-store-jvms");
                environment.put("peerPlacement", DOCKER_PEERS ? "isolated-docker-bridge" : "benchmark-host");
                environment.put("hotApiVirtualThreads", Boolean.getBoolean("vf.load.hotApiVirtualThreads"));
                environment.put("hotApiProcessors", hotProcessorHint(false));
                if (RESULT_API_CONNECTIONS > 0) environment.put("resultApiProcessors", hotProcessorHint(true));
                environment.put("apiActiveProcessorCountScope", "JVM sizing hints on shared host");
                environment.put("workerProcessors", Integer.getInteger("vf.load.workerProcessors", 0));
                if (HOT_API_POOL_SIZE > 0 && CONNECTION_ATTRIBUTION)
                        environment.put("connectionAttributionApiScope", "store-api");
                if (WORKER_JAR != null)
                        environment.put("workerTotalConnections", WORKER_COUNT * WORKER_POOL_SIZE);
                return environment;
        }

        private ProcessBuilder peerProcess(Path log, int poolSize, boolean httpApi, boolean dockerPeer) {
                Path root = Path.of("").toAbsolutePath();
                String jdbcUrl = database.getJdbcUrl();
                if (dockerPeer) {
                        var address = URI.create(jdbcUrl.substring("jdbc:".length()));
                        jdbcUrl = jdbcUrl.replace("//" + address.getRawAuthority() + "/", "//claim-mysql:3306/");
                }
                var builder = new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-Duser.home=" + (dockerPeer ? "/tmp" : root.resolve(".local/java-user")),
                                "-Djava.io.tmpdir=" + (dockerPeer ? "/tmp" : root.resolve(".local/tmp")),
                                "-jar",
                                Path.of(WORKER_JAR).toAbsolutePath().toString(),
                                "--server.port=" + (dockerPeer && httpApi ? PEER_HTTP_PORT : 0),
                                "--spring.datasource.hikari.maximum-pool-size=" + poolSize,
                                "--spring.datasource.url=" + jdbcUrl,
                                "--spring.datasource.username=" + database.getUsername(),
                                "--spring.datasource.password=" + database.getPassword(),
                                "--spring.data.redis.host=" + (dockerPeer ? "claim-redis" : REDIS.getHost()),
                                "--spring.data.redis.port=" + (dockerPeer ? 6379 : REDIS.getMappedPort(6379)),
                                "--voucherflow.messaging.status-cache-enabled=" + statusCacheEnabled,
                                "--voucherflow.messaging.service-rate=" + queueProperties.serviceRate(),
                                "--voucherflow.messaging.queue-budget=" + queueProperties.queueBudget(),
                                "--voucherflow.messaging.feedback.mode=" + feedbackProperties.mode(),
                                "--voucherflow.messaging.feedback.max-rate=" + feedbackProperties.maxRate(),
                                "--voucherflow.messaging.endpoints=" + (dockerPeer ? MQ.bridgeEndpoint() : MQ.endpoint()),
                                "--voucherflow.messaging.ticket-secret=" + TICKET_KEY);
                builder.environment().keySet().removeIf(name -> name.startsWith("VF_"));
                return builder.redirectErrorStream(true).redirectOutput(log.toFile());
        }

        private Peer startWorker(Path log, QueuedWorkerDiagnostics probe) throws Exception {
                var builder = peerProcess(log, WORKER_POOL_SIZE, false, DOCKER_PEERS);
                int processors = Integer.getInteger("vf.load.workerProcessors", 0);
                if (processors > 0) builder.command().add(1, "-XX:ActiveProcessorCount=" + processors);
                builder.command().addAll(List.of(
                                "--voucherflow.messaging.enabled=true",
                                "--voucherflow.messaging.producer-enabled=false",
                                "--voucherflow.messaging.consumer-enabled=" + !SQL_INBOX,
                                "--voucherflow.messaging.inbox-worker-enabled=" + SQL_INBOX,
                                "--voucherflow.messaging.inbox-worker-parallelism=" + queueProperties.consumerThreads(),
                                "--voucherflow.messaging.inbox-worker-batch-size=" + WORKER_BATCH_SIZE,
                                "--voucherflow.messaging.result-wait-enabled=" + WAIT_FOR_RESULT,
                                "--voucherflow.messaging.result-wait-subscribe-enabled=" + (RESULT_API_CONNECTIONS == 0),
                                "--voucherflow.fulfillment.worker-enabled=false",
                                "--voucherflow.messaging.worker-engine=" + (UNIT_POOL ? "UNIT_POOL" : "COUNTER"),
                                "--voucherflow.inventory.unit-pool-low-water=" + unitPoolLowWater,
                                "--voucherflow.inventory.unit-pool-target=" + unitPoolTarget,
                                "--voucherflow.inventory.unit-pool-refill-ms=" + unitPoolRefillMs,
                                "--voucherflow.messaging.worker-rate=" + WORKER_RATE,
                                "--voucherflow.messaging.worker-batch-size=" + WORKER_BATCH_SIZE,
                                "--voucherflow.messaging.worker-receive-batch-size=" + workerReceiveBatchSize,
                                "--voucherflow.messaging.consumer-threads=" + queueProperties.consumerThreads(),
                                "--voucherflow.messaging.worker-bucket-groups=" + BUCKET_GROUPS,
                                "--logging.level." + COMMIT_LOGGER + "=DEBUG"));
                if (WORKER_DIAGNOSTICS) builder.command().add("--logging.level." + DELIVERY_LOGGER + "=DEBUG");
                if (probe != null) probe.enable(builder, Path.of(WORKER_JAR).toAbsolutePath());
                return startPeer(builder, log, false, probe);
        }

        private Peer startHotApi(Path log, boolean resultsOnly) throws Exception {
                int poolSize = resultsOnly ? RESULT_API_CONNECTIONS : HOT_API_POOL_SIZE - RESULT_API_CONNECTIONS;
                var builder = peerProcess(log, poolSize, true, DOCKER_PEERS);
                int processors = hotProcessorHint(resultsOnly);
                if (processors > 0) builder.command().add(1, "-XX:ActiveProcessorCount=" + processors);
                String campaigns = feedbackProperties.campaigns().stream().sorted().map(String::valueOf)
                                .collect(java.util.stream.Collectors.joining(","));
                builder.command().addAll(List.of(
                                "--server.address=" + (DOCKER_PEERS ? "0.0.0.0" : "127.0.0.1"),
                                "--spring.threads.virtual.enabled=" + Boolean.getBoolean("vf.load.hotApiVirtualThreads"),
                                "--voucherflow.messaging.enabled=true",
                                "--voucherflow.messaging.producer-enabled=" + (!resultsOnly && !SQL_INBOX),
                                "--voucherflow.messaging.consumer-enabled=false",
                                "--voucherflow.messaging.inbox-producer-enabled=" + (!resultsOnly && SQL_INBOX),
                                "--voucherflow.messaging.inbox-admission-batch-size=" + INBOX_ADMISSION_BATCH_SIZE,
                                "--voucherflow.messaging.inbox-admission-batch-window-ms=" + INBOX_ADMISSION_BATCH_WINDOW_MS,
                                "--voucherflow.messaging.result-wait-enabled=" + WAIT_FOR_RESULT,
                                "--voucherflow.messaging.result-wait-subscribe-enabled=" + (resultsOnly || RESULT_API_CONNECTIONS == 0),
                                "--voucherflow.fulfillment.worker-enabled=false",
                                "--voucherflow.messaging.unit-pool-producer-enabled=" + (!resultsOnly && UNIT_POOL),
                                "--voucherflow.messaging.feedback.campaigns=" + campaigns,
                                "--voucherflow.messaging.status-db-concurrency=" + statusDbConcurrency,
                                "--voucherflow.messaging.status-poll-optimization=" + adaptivePollDelay,
                                "--voucherflow.messaging.initial-poll-backoff=" + initialPollBackoff,
                                "--voucherflow.session-store=redis",
                                "--voucherflow.cache.enabled=true",
                                "--voucherflow.rate-limit.enabled=true",
                                "--voucherflow.rate-limit.user-limit=" + rateLimitProperties.userLimit(),
                                "--voucherflow.rate-limit.window=" + rateLimitProperties.window(),
                                "--voucherflow.rate-limit.queued-rate=" + rateLimitProperties.queuedRate(),
                                "--voucherflow.rate-limit.queued-burst=" + rateLimitProperties.queuedBurst()));
                if (resultsOnly || RESULT_API_CONNECTIONS == 0)
                        builder.command().add("--voucherflow.messaging.result-voucher-batch-size=" + resultVoucherBatchSize);
                if (INGRESS_DIAGNOSTICS && !resultsOnly) builder.command().add("--logging.level." + INGRESS_LOGGER + "=DEBUG");
                return startPeer(builder, log, true, null);
        }

        private static int hotProcessorHint(boolean resultsOnly) {
                if (RESULT_API_CONNECTIONS == 0 || HOT_API_PROCESSORS == 0) return HOT_API_PROCESSORS;
                if (HOT_API_PROCESSORS == 1) return 1;
                int proportionalShare = (int) Math.round((double) HOT_API_PROCESSORS * RESULT_API_CONNECTIONS / HOT_API_POOL_SIZE);
                int resultShare = Math.clamp(proportionalShare, 1, HOT_API_PROCESSORS - 1);
                return resultsOnly ? resultShare : HOT_API_PROCESSORS - resultShare;
        }

        private Peer startStoreApi(Path log, int supplierPort) throws IOException {
                // This peer and the supplier fixture use the same native loopback. Hot API and Workers may use Docker.
                var builder = peerProcess(log, API_CONNECTIONS - 1, true, false);
                builder.command().addAll(List.of(
                                "--server.address=127.0.0.1",
                                "--voucherflow.messaging.enabled=true",
                                "--voucherflow.messaging.producer-enabled=false",
                                "--voucherflow.messaging.consumer-enabled=false",
                                "--voucherflow.session-store=redis",
                                "--voucherflow.cache.enabled=true",
                                "--voucherflow.rate-limit.enabled=true",
                                "--voucherflow.rate-limit.user-limit=" + rateLimitProperties.userLimit(),
                                "--voucherflow.rate-limit.campaign-limit=" + rateLimitProperties.campaignLimit(),
                                "--voucherflow.rate-limit.window=" + rateLimitProperties.window(),
                                "--voucherflow.write-isolation.enabled=" + storeWriteIsolation(),
                                "--voucherflow.write-isolation.redeem-connections=" + reservedRedemptionConnections,
                                "--voucherflow.fulfillment.enabled=true",
                                "--voucherflow.fulfillment.base-url=http://127.0.0.1:" + supplierPort,
                                "--voucherflow.fulfillment.api-token=" + supplier.getApiToken(),
                                "--voucherflow.fulfillment.callback-secret=" + supplier.getCallbackSecret()));
                return new Peer(builder.start(), null, null);
        }

        private record Peer(Process process, GenericContainer<?> container, OutputStream logOutput) implements AutoCloseable {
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

        private static Peer startPeer(ProcessBuilder builder, Path log, boolean hotApi, QueuedWorkerDiagnostics probe)
                        throws IOException {
                if (!DOCKER_PEERS) return new Peer(builder.start(), null, null);
                Path hostJar = Path.of(WORKER_JAR).toAbsolutePath();
                var command = new ArrayList<>(builder.command());
                command.set(0, "java");
                command.addAll(1, List.of("-Dmq.consoleAppender.enabled=true", "-Drocketmq.log.level=warn"));
                Collections.replaceAll(command, hostJar.toString(), PEER_JAR);
                var container = new GenericContainer<>("eclipse-temurin:21-jre")
                                .withNetwork(MQ.network())
                                .withStartupAttempts(1)
                                .withCopyFileToContainer(MountableFile.forHostPath(hostJar), PEER_JAR)
                                .waitingFor(Wait.forLogMessage(".*Started VoucherFlowApplication.*\\n", 1)
                                                .withStartupTimeout(Duration.ofSeconds(60)));
                if (probe != null) {
                        Collections.replaceAll(command, "-Dloader.path=" + probe.probeJar().toAbsolutePath(), "-Dloader.path=" + PEER_PROBE);
                        container.withCopyFileToContainer(MountableFile.forHostPath(probe.probeJar()), PEER_PROBE);
                }
                if (hotApi) {
                        container.withExposedPorts(PEER_HTTP_PORT).withCreateContainerCmdModifier(cmd ->
                                        cmd.getHostConfig().withPortBindings(new PortBinding(
                                                        Ports.Binding.bindIp("127.0.0.1"), new ExposedPort(PEER_HTTP_PORT))));
                }
                var output = Files.newOutputStream(log);
                try {
                        container.withCommand(command.toArray(String[]::new)).withLogConsumer(frame -> {
                                if (frame.getType() == OutputFrame.OutputType.END) return;
                                try {
                                        output.write(frame.getBytes());
                                } catch (IOException e) {
                                        throw new UncheckedIOException(e);
                                }
                        }).start();
                        return new Peer(null, container, output);
                } catch (RuntimeException e) {
                        try (output; container) {
                                throw e;
                        }
                }
        }

        private static int awaitApiPort(Peer process, Path log) throws Exception {
                awaitWorkerStartup(List.of(process), List.of(log));
                var portLine = Pattern.compile("Tomcat started on port (\\d+)");
                try (var lines = Files.lines(log, StandardCharsets.ISO_8859_1)) {
                        return lines.map(portLine::matcher).filter(java.util.regex.Matcher::find)
                                        .mapToInt(match -> Integer.parseInt(match.group(1))).findFirst()
                                        .orElseThrow(() -> new IllegalStateException("API port missing from " + log));
                }
        }

        private JsonNode hotApiMeter(String name, String tag) throws Exception {
                return apiMeter(hotApiPort, name, tag);
        }

        private JsonNode apiMeter(int targetPort, String name, String tag) throws Exception {
                var reply = call(targetPort, admin, "/actuator/metrics/" + name + (tag == null ? "" : "?tag=" + tag),
                                null, Map.of());
                assertThat(reply.status).as("API metric %s", name).isIn(200, 404);
                return reply.status == 404 ? json.createObjectNode() : reply.body;
        }

        private double hotApiMeter(String name, String tag, String statistic) throws Exception {
                return meterStatistic(hotApiMeter(name, tag), statistic);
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
                        if ("broker.ack".equals(stage)) brokerAckTotalMs = 1000 * meterStatistic(meter, "TOTAL_TIME");
                }
                Map<String, Long> rejections = new TreeMap<>();
                for (String scope : List.of("claim_user", "claim_campaign"))
                        rejections.put(scope, (long) hotApiMeter("voucherflow.admission.requests",
                                        "scope:" + scope + "&tag=outcome:rejected", "COUNT"));
                Map<String, Long> throttles = new TreeMap<>();
                for (String reason : THROTTLE_REASONS)
                        throttles.put(reason, (long) hotApiMeter("vf.claim.queue.throttled.reason", "reason:" + reason, "COUNT"));
                return new HotApiMetrics(stages, brokerAckTotalMs,
                                (long) meterStatistic(apiMeter(resultPort(), "vf.claim.status.origin", null), "COUNT"),
                                (long) meterStatistic(apiMeter(resultPort(), "vf.claim.status.cache", "outcome:hit"), "COUNT"),
                                throttles, rejections);
        }

        private VoucherResultMetrics voucherResultMetrics() throws Exception {
                int port = hotApiPort == 0 ? 0 : resultPort();
                return new VoucherResultMetrics(summaryTotal(port, "vf.claim.result.voucher.batch.rows"),
                                timerTotal(port, "vf.claim.result.voucher.origin.time"));
        }

        private InboxAdmissionMetrics inboxAdmissionMetrics() throws Exception {
                return new InboxAdmissionMetrics(summaryTotal(hotApiPort, "vf.claim.inbox.admission.batch.rows"),
                                timerTotal(hotApiPort, "vf.claim.inbox.admission.queue.time"),
                                timerTotal(hotApiPort, "vf.claim.inbox.admission.commit.time"));
        }

        private MeterTotal summaryTotal(int apiPort, String name) throws Exception {
                if (apiPort == 0) {
                        var summary = metrics.find(name).summary();
                        return summary == null ? null : new MeterTotal(summary.count(), summary.totalAmount());
                }
                var meter = apiMeter(apiPort, name, null);
                return meter.has("measurements")
                                ? new MeterTotal((long) meterStatistic(meter, "COUNT"), meterStatistic(meter, "TOTAL"))
                                : null;
        }

        private MeterTotal timerTotal(int apiPort, String name) throws Exception {
                if (apiPort == 0) {
                        var timer = metrics.find(name).timer();
                        return timer == null ? null : new MeterTotal(timer.count(), timer.totalTime(TimeUnit.MILLISECONDS));
                }
                var meter = apiMeter(apiPort, name, null);
                return meter.has("measurements")
                                ? new MeterTotal((long) meterStatistic(meter, "COUNT"), 1000 * meterStatistic(meter, "TOTAL_TIME"))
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

        private static Map<Long, Long> commitTimes(List<Path> logs, long campaign, int expected,
                        Map<String, Integer> perWorker) throws Exception {
                var event = Pattern.compile("VF_CLAIM_COMMITTED " + campaign + " ([0-9]+) ([0-9]{13})$");
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                while (true) {
                        Map<Long, Long> times = new HashMap<>();
                        for (Path log : logs) {
                            Set<Long> workerUsers = new java.util.HashSet<>();
                            try (var lines = Files.lines(log, StandardCharsets.ISO_8859_1)) {
                                lines.forEach(line -> {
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
                        if (times.size() >= expected || System.nanoTime() >= deadline)
                                return times;
                        Thread.sleep(100);
                }
        }

        record Warmup(int count, int rate, long elapsedMs, boolean resultsEnabled, String resultProtocol,
                        int resultCount, long resultsVerified, int resultRequests, long detailEndpointRequests,
                        Map<String, Long> resultOutcomes, long resultsElapsedMs) {}

        private Warmup warmup(Peer hotApi, Path log) throws Exception {
                int size = Integer.getInteger("vf.load.warmupCount", Math.min(200, users.size()));
                int rate = Integer.getInteger("vf.load.warmupRate", 40);
                assertThat(size).as("Warmup uses existing benchmark users").isBetween(1, users.size());
                assertThat(rate).as("Warmup arrivals per second").isPositive();
                long campaign = queuedCampaign(size).campaignId();
                int first = hotApi == null ? 0 : 1;
                var accepted = new ArrayList<Sample>(size);
                if (hotApi != null) accepted.add(awaitHotApiReceipt(hotApi, log, campaign));
                long start = System.nanoTime();
                var clientClock = ClientClock.capture();
                try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
                        var receipts = new ArrayList<Future<Sample>>();
                        for (int i = first; i < size; i++) {
                                long due = start + (i - first) * 1_000_000_000L / rate;
                                awaitArrival(due);
                                var event = new Event("queued", i, 0);
                                receipts.add(
                                                pool.submit(
                                                                () -> execute(
                                                                                event,
                                                                                clientClock.millis(due),
                                                                                clientClock,
                                                                                campaign,
                                                                                0,
                                                                                0,
                                                                                List.of())));
                        }
                        for (var receipt : receipts) {
                                Sample sample = receipt.get();
                                assertThat(sample.valid).isTrue();
                                accepted.add(sample);
                        }
                }
                long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
                while (count("SELECT COUNT(*) FROM user_vouchers WHERE campaign_id=?", campaign) != size
                                || warmupPending(campaign)) {
                        if (System.nanoTime() >= end)
                                throw new AssertionError("Claim worker did not drain warmup");
                        Thread.sleep(100);
                }
                long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                if (!WARMUP_RESULTS) return new Warmup(size, rate, elapsed, false, null, 0, 0, 0, 0, Map.of(), 0);
                return warmupResults(campaign, accepted, rate, elapsed);
        }

        private boolean warmupPending(long campaign) {
                if (SQL_INBOX) {
                        return count("SELECT COUNT(*) FROM claim_inbox WHERE campaign_id=? AND status='PENDING'", campaign) != 0;
                }
                return redis.opsForZSet().zCard("vf:{claim-queue}:accepted") != 0
                        || redis.opsForZSet().zCard("vf:{claim-queue}:sending") != 0;
        }

        private Warmup warmupResults(long campaign, List<Sample> accepted, int rate, long postElapsed) throws InterruptedException {
                var decisions = new HashMap<Long, Decision>();
                decisionsFor(campaign).forEach(decision -> decisions.put(decision.user, decision));
                var clock = ClientClock.capture();
                long start = System.nanoTime();
                long spacing = Math.ceilDiv(1_000_000_000L, rate);
                int inflight = Math.max(1, Math.min(rate, Integer.getInteger("vf.load.inflight", 256)));
                var slots = new Semaphore(inflight);
                var polls = new LivePolls(start, start + accepted.size() * spacing + TimeUnit.SECONDS.toNanos(45));
                try (polls) {
                        long due = start;
                        for (Sample sample : accepted) {
                                awaitArrival(due);
                                slots.acquire();
                                polls.clients.execute(() -> {
                                        try {
                                                polls.poll(sample);
                                        } finally {
                                                slots.release();
                                        }
                                });
                                due = System.nanoTime() + spacing;
                        }
                }
                long verified = accepted.stream().filter(sample -> {
                        var decision = decisions.get(sample.user);
                        var visible = polls.terminal.get(sample.user);
                        var detail = polls.details.get(sample.user);
                        return decision != null && Objects.equals(sample.claimId, decision.claimId)
                                        && visible != null && visible.matches(decision) && detail != null
                                        && detail.observedNanos != null && "DETAIL_VERIFIED".equals(
                                                        detail.verify(decision, campaign, clock.millis(detail.observedNanos)));
                }).count();
                assertThat(verified).as("Warmup owner voucher results, status outcomes: %s", new TreeMap<>(polls.outcomes))
                                .isEqualTo(accepted.size());
                return new Warmup(accepted.size(), rate, postElapsed, true, resultProtocol(), accepted.size(), verified,
                                polls.durations.size(), polls.detailRequests.sum(), new TreeMap<>(polls.outcomes),
                                TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
        }

        private Sample awaitHotApiReceipt(Peer process, Path log, long campaign) throws InterruptedException {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                var event = new Event("queued", 0, 0);
                var clientClock = ClientClock.capture();
                while (process.isAlive() && System.nanoTime() < deadline) {
                        var probe = execute(event, clientClock.millis(System.nanoTime()), clientClock, campaign, 0, 0, List.of());
                        if (probe.valid) return probe;
                        if (probe.status != 0 && probe.status != 503 && probe.status != 429) {
                                throw new IllegalStateException("Hot API warmup rejected: " + probe.code + "; see " + log);
                        }
                        Thread.sleep(500);
                }
                throw new IllegalStateException("Hot API did not accept a warmup claim; see " + log);
        }

        private Map<String, Object> round(String scenario, int round, List<Path> workerLogs, Path reportPath) throws Exception {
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
                var samples = new ArrayList<Sample>();
                var slots = new Semaphore(Integer.getInteger("vf.load.inflight", 256));
                var oldestAge = new AtomicLong();
                var peakOrigin = new AtomicLong();
                var minimumRate = new AtomicLong(Long.MAX_VALUE);
                var peakPending = new AtomicLong();
                var pendingSamples = new ConcurrentLinkedQueue<PendingSample>();
                int remoteBefore = remote.size();
                var origins = metrics.counter("vf.claim.status.origin");
                var hits = metrics.counter("vf.claim.status.cache", "outcome", "hit");
                double originsBefore = origins.count(), hitsBefore = hits.count();
                var initialHotApiMetrics = hotApiPort == 0 ? null : hotApiMetrics();
                var initialVoucherMetrics = INCLUDE_VOUCHER ? voucherResultMetrics() : null;
                var initialInboxMetrics = SQL_INBOX ? inboxAdmissionMetrics() : null;
                try (var leaseWindow = CONNECTION_ATTRIBUTION ? new ApiLeaseProbe.Window(
                                jdbc.getDataSource().unwrap(ApiLeaseProbe.Pool.class), hot, direct, supplierCampaign) : null;
                                var diagnostics = QueuedLoadDiagnostics.start(jdbc);
                                var monitor = Executors.newSingleThreadScheduledExecutor()) {
                        var monitoring = monitor.scheduleAtFixedRate(
                                        () -> {
                                                var activeOrigin = metrics.find("vf.claim.status.origin.active").gauge();
                                                if (activeOrigin != null) peakOrigin.accumulateAndGet((long) activeOrigin.value(), Math::max);
                                                var recommendation = metrics.find("vf.claim.feedback.recommended.rate").gauge();
                                                if (recommendation != null && Double.isFinite(recommendation.value())) {
                                                        minimumRate.accumulateAndGet((long) recommendation.value(), Math::min);
                                                }
                                                var pending = samplePending(hot);
                                                oldestAge.accumulateAndGet(pending.oldestAgeMs(), Math::max);
                                                peakPending.accumulateAndGet(pending.pending(), Math::max);
                                                pendingSamples.add(pending);
                                        },
                                        0,
                                        250,
                                        TimeUnit.MILLISECONDS);
                        var clientClock = ClientClock.capture();
                        var calibration = new RoundCalibration(clientClock);
                        for (int reading = 0; reading < 3; reading++) calibration.sample(CommitClockEvidence.Phase.BEFORE);
                        stageRegistry.beginRound();
                        long startNs = System.nanoTime(), startMs = clientClock.millis(startNs);
                        var brokerAck = metrics.timer("vf.claim.queue.broker.ack.time");
                        var initialThrottleReasons = throttleReasons();
                        var initialAdmissionRejections = admissionRejections();
                        long initialAckCount = brokerAck.count();
                        double initialAckMs = brokerAck.totalTime(TimeUnit.MILLISECONDS);
                        long burstStartMs = startMs + surgeStart * 1000L;
                        long burstEndMs = burstStartMs + hotCount * 1000L / burstRate;
                        long burstStartNs = startNs + TimeUnit.SECONDS.toNanos(surgeStart);
                        long burstEndNs = burstStartNs + hotCount * 1_000_000_000L / burstRate;
                        var calibrationTask = monitor.scheduleAtFixedRate(() -> {
                                if (System.nanoTime() < burstEndNs) calibration.sample(CommitClockEvidence.Phase.DURING);
                        }, surgeStart, 1, TimeUnit.SECONDS);
                        var polls = new LivePolls(startNs, burstEndNs + TimeUnit.SECONDS.toNanos(drainSeconds));
                        int minAvailableSlots = slots.availablePermits();
                        try (polls; var pool = Executors.newVirtualThreadPerTaskExecutor()) {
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
                                                                                null, null, 0, 0, 0));
                                                continue;
                                        }
                                        minAvailableSlots = Math.min(minAvailableSlots, slots.availablePermits());
                                        futures.add(
                                                        pool.submit(
                                                                        () -> {
                                                                                try {
                                                                                        Sample result = execute(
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
                                for (var f : futures)
                                        samples.add(f.get());
                        }

                        // 核对所有计划用户。HTTP 回执丢失的指令也可能已经落库。
                        long deadline = Math.max(burstEndMs, startMs + (mixed ? mixedSeconds * 1000L : 0))
                                        + drainSeconds * 1000L;
                        int accepted = (int) samples.stream()
                                        .filter(s -> s.event.type.equals("queued") && s.valid)
                                        .count();
                        var submittedUsers = samples.stream()
                                        .filter(
                                                        s -> s.event.type.equals("queued")
                                                                        && !s.code.equals("NOT_SENT")
                                                                        && s.status != 429)
                                        .map(Sample::user)
                                        .collect(java.util.stream.Collectors.toSet());
                        while (System.currentTimeMillis() < deadline) {
                                if (count("SELECT COUNT(*) FROM claim_results WHERE campaign_id=?",
                                                hot) >= submittedUsers.size()
                                                && (!mixed
                                                                || count(
                                                                                "SELECT COUNT(*) FROM fulfillment_orders WHERE campaign_id=? AND status IN ('PENDING','UNKNOWN')",
                                                                                supplierCampaign) == 0))
                                        break;
                                Thread.sleep(150);
                        }
                        long leaseWindowEndMs = System.currentTimeMillis();
                        if (leaseWindow != null) leaseWindow.close();
                        List<Decision> decisions = decisionsFor(hot);
                        Map<Long, Decision> byUser = new HashMap<>();
                        decisions.forEach(d -> byUser.put(d.user, d));
                        var hotSamples = samples.stream().filter(s -> s.event.type.equals("queued"))
                                        .sorted(Comparator.comparingInt(s -> s.event.index)).toList();
                        long issued = decisions.stream().filter(d -> d.voucher != null).count();
                        long rejected = decisions.stream().filter(d -> "OUT_OF_STOCK".equals(d.rejection)).count();
                        long lastDecision = decisions.stream().mapToLong(Decision::decidedMs).max().orElse(0);
                        var terminalMs = new ArrayList<Long>();
                        for (Sample s : hotSamples) {
                                Decision d = byUser.get(s.user);
                                if (d != null && d.voucher != null)
                                        terminalMs.add(Math.max(0, d.completedMs - s.plannedMs));
                        }
                        var apiDiagnostics = diagnostics.finish();
                        long statusOrigins = (long) (origins.count() - originsBefore);
                        long statusHits = (long) (hits.count() - hitsBefore);
                        var finalHotApiMetrics = initialHotApiMetrics == null ? null : hotApiMetrics();
                        var resultVoucherMetrics = initialVoucherMetrics == null ? null : voucherResultMetrics().minus(initialVoucherMetrics);
                        var inboxMetrics = initialInboxMetrics == null ? null : inboxAdmissionMetrics().minus(initialInboxMetrics);
                        if (finalHotApiMetrics != null) {
                                statusOrigins = finalHotApiMetrics.statusOrigins - initialHotApiMetrics.statusOrigins;
                                statusHits = finalHotApiMetrics.statusHits - initialHotApiMetrics.statusHits;
                        }
                        long queryMismatch = verifyTickets(hotSamples.stream()
                                        .filter(s -> !polls.terminal.containsKey(s.user)).toList(), byUser);
                        var perWorker = new LinkedHashMap<String, Integer>();
                        var committed = commitTimes(workerLogs, hot, decisions.size(), perWorker);
                        calibrationTask.cancel(false);
                        for (int reading = 0; reading < 3; reading++) calibration.sample(CommitClockEvidence.Phase.AFTER);
                        var databaseClock = calibration.database();
                        var commitClock = calibration.commit(databaseClock);
                        boolean allDecisionsCaptured = !byUser.isEmpty() && committed.keySet().equals(byUser.keySet());
                        long committedDecisionSamples = byUser.keySet().stream().filter(committed::containsKey).count();
                        Long committedDrainMs = null;
                        if (allDecisionsCaptured && commitClock.valid()) {
                                long lastCommit = committed.values().stream().mapToLong(commitClock::latest).max().orElseThrow();
                                long lastSent = hotSamples.stream().mapToLong(Sample::startedMs).max().orElseThrow();
                                committedDrainMs = Math.max(0, lastCommit - lastSent);
                        }
                        var committedVoucherMs = hotSamples.stream()
                                        .filter(s -> byUser.containsKey(s.user) && byUser.get(s.user).voucher != null)
                                        .filter(s -> commitClock.valid() && committed.containsKey(s.user))
                                        .map(s -> commitClock.latest(committed.get(s.user)) - s.plannedMs)
                                        .toList();
                        var arrivals = deliveryEvidence(hotSamples, byUser, committed, commitClock, databaseClock,
                                        polls, startNs, clientClock, hot);
                        int hotDurationSeconds = (int) Math.ceil((burstEndMs - burstStartMs) / 1000.0);
                        var delivery = ClaimDeliveryEvidence.summarize(arrivals, burstStartMs, 0, hotDurationSeconds);
                        long uniqueReceipts = hotSamples.stream()
                                        .filter(Sample::valid)
                                        .map(Sample::claimId)
                                        .distinct()
                                        .count();
                        long missingAccepted = hotSamples.stream().filter(s -> s.valid && !byUser.containsKey(s.user))
                                        .count();
                        long unresolved = submittedUsers.stream().filter(id -> !byUser.containsKey(id)).count();
                        var stats = accounting.inspect(hot);
                        boolean hotSingleLedger = count("SELECT local_ledger_version FROM campaigns WHERE id=?", hot) == 2;
                        long mismatchedHotFacts = hotSamples.stream().filter(s -> {
                                Decision d = byUser.get(s.user);
                                String expectedClaim = ClaimCommand.idFor(hot, s.user).toString();
                                return (s.valid && !expectedClaim.equals(s.claimId))
                                                || (d != null && (!expectedClaim.equals(d.claimId)
                                                                || (d.voucher != null && !d.usableAndOwned)));
                        }).count();
                        var inboxAudit = SQL_INBOX ? inboxAudit(hot) : null;
                        boolean consistent = stats.consistent()
                                        && issued <= hotStock
                                        && queryMismatch == 0
                                        && accepted > 0
                                        && uniqueReceipts == accepted
                                        && missingAccepted == 0
                                        && unresolved == 0
                                        && (inboxAudit == null || (inboxAudit.rows() == decisions.size()
                                                && inboxAudit.pending() == 0 && inboxAudit.occupied() == 0
                                                && inboxAudit.missingDecision() == 0))
                                        && decisions.size() == issued + rejected
                                        && (!soldout ? rejected == 0 : rejected == 0 || issued == hotStock)
                                        && stats.voucherCount() == issued
                                        && mismatchedHotFacts == 0
                                        && stats.reserveCount() == (hotSingleLedger ? 0 : issued)
                                        && stats.confirmCount() == (hotSingleLedger ? 0 : issued)
                                        && stats.localIssueCount() == (hotSingleLedger ? issued : 0);

                        var report = new LinkedHashMap<String, Object>();
                        report.put("scenario", scenario);
                        report.put("startEpochMs", startMs);
                        report.put("sameHostClock", !DOCKER_PEERS);
                        report.put("commitClock", commitClock);
                        report.put("databaseClock", databaseClock);
                        report.put("hotCampaignId", hot);
                        report.put("claimEngineVersion", UNIT_POOL ? 2 : 1);
                        report.put("missingOrMismatchedHotFacts", mismatchedHotFacts);
                        if (leaseWindow != null)
                                report.put("connectionAttribution", ConnectionAttribution.report(
                                                leaseWindow.samples, workerLogs, startMs, leaseWindowEndMs));
                        if (WORKER_DIAGNOSTICS)
                                report.put("workerTimeline", QueuedWorkerDiagnostics.timeline(
                                                workerLogs, hot, startMs, hotSamples, polls.requestsBySecond,
                                                byUser.keySet(), WORKER_POOL_SIZE));
                        if (!apiDiagnostics.isEmpty()) {
                                report.put("apiDiagnostics", apiDiagnostics);
                                if (SEPARATE_STORE_API) report.put("apiDiagnosticsScope", "driver-fixture");
                        }
                        report.put("worker", WORKER_JAR == null ? "embedded" : "separate-jvm");
                        report.put("workerRate", WORKER_RATE);
                        report.put("messagingConfiguration", Map.of(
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
                        if (resultVoucherMetrics != null) report.put("resultVoucherMetrics", resultVoucherMetrics);
                        report.put("peakSampledStatusOriginConcurrency", finalHotApiMetrics == null ? peakOrigin.get() : null);
                        report.put("feedbackMode", feedbackProperties.mode().name().toLowerCase(java.util.Locale.ROOT));
                        report.put("minimumSuggestedAdmissionRate", minimumRate.get() == Long.MAX_VALUE ? null : minimumRate.get());
                        report.put("workerBatchSize", Math.min(BUCKET_GROUPS && !UNIT_POOL ? 2 : WORKER_BATCH_SIZE, WORKER_RATE));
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
                                report.put("middleDecisionsPerSecond", (upper - trim) * 1000.0
                                                / (commitTimes.get(upper) - commitTimes.get(trim)));
                        var stageTimings = stageRegistry.timings();
                        double meanBrokerAckMs = (brokerAck.totalTime(TimeUnit.MILLISECONDS) - initialAckMs)
                                        / Math.max(1, brokerAck.count() - initialAckCount);
                        if (finalHotApiMetrics != null) {
                                for (String stage : QUEUE_STAGES) {
                                        int stageCount = finalHotApiMetrics.stageCounts.get(stage) - initialHotApiMetrics.stageCounts.get(stage);
                                        stageTimings.put(stage, new StageTiming(stageCount, null, null));
                                }
                                meanBrokerAckMs = (finalHotApiMetrics.brokerAckTotalMs - initialHotApiMetrics.brokerAckTotalMs)
                                                / Math.max(1, stageTimings.get("broker.ack").count());
                        }
                        report.put("apiStageTimingsMs", stageTimings);
                        report.put("apiStageMetricSource", finalHotApiMetrics == null ? "embedded-api" : "hot-api-actuator");
                        if (INGRESS_DIAGNOSTICS) {
                                Path log = reportPath.resolveSibling(hotApiPort == 0 ? "queued-api-ingress.log" : "queued-hot-api.log");
                                report.put("ingressTraceTimings", QueuedIngressDiagnostics.report(log, hot, hotSamples, commitClock));
                        }
                        report.put("sessionStore", sessionStore());
                        report.put("meanBrokerAckMs", SQL_INBOX ? null : meanBrokerAckMs);
                        report.put("claimDispatch", SQL_INBOX ? "SQL_INBOX" : "BROKER");
                        if (inboxAudit != null) {
                                report.put("inboxAudit", inboxAudit);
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
                                report.put("hotPoolSettings", Map.of("lowWaterPerBucket", unitPoolLowWater,
                                                "targetPerBucket", unitPoolTarget, "refillDelayMs", unitPoolRefillMs));
                                report.put("hotPoolRefillBatchesDuringWindow", jdbc.queryForObject("""
                                                SELECT COUNT(*) FROM stock_unit_replenishments WHERE campaign_id=?
                                                AND UNIX_TIMESTAMP(created_at)*1000 >= ? AND UNIX_TIMESTAMP(created_at)*1000 < ?
                                                """, Long.class, hot,
                                                databaseClock.valid() ? burstStartMs - databaseClock.lowerClientOffsetMs() : burstEndMs,
                                                databaseClock.valid() ? burstEndMs - databaseClock.upperClientOffsetMs() - 1 : burstEndMs));
                        }
                        report.put("hotStock", hotStock);
                        report.put("plannedHot", hotCount);
                        long rateLimited = hotSamples.stream().filter(s -> s.status == 429).count();
                        var sentHot = hotSamples.stream().filter(s -> s.startedMs > 0).toList();
                        long notSent = hotSamples.size() - sentHot.size();
                        long sentInWindow = sentHot.stream()
                                        .filter(s -> inWindow(s.sentNanos, burstStartNs, burstEndNs)).count();
                        boolean strictHotWindowMet = sentInWindow == hotCount;
                        report.put("sentHot", sentHot.size());
                        report.put("sentInHotWindow", sentInWindow);
                        report.put("strictHotWindowMet", strictHotWindowMet);
                        report.put("lastHotSendMs", sentHot.stream().mapToLong(Sample::startedMs)
                                        .boxed().max(Long::compareTo).orElse(null));
                        report.put("hotDispatchP95Ms", p95(sentHot.stream()
                                        .map(s -> TimeUnit.NANOSECONDS.toMillis(s.sentNanos - startNs - s.event.offset)).toList()));
                        report.put("hotPlannedBySecond", hotSamples.stream().collect(java.util.stream.Collectors.groupingBy(
                                        s -> Math.floorDiv(s.plannedMs - burstStartMs, 1000), TreeMap::new,
                                        java.util.stream.Collectors.counting())));
                        report.put("hotSendsBySecond", sentHot.stream().collect(java.util.stream.Collectors.groupingBy(
                                        s -> Math.floorDiv(s.sentNanos - burstStartNs, 1_000_000_000L), TreeMap::new,
                                        java.util.stream.Collectors.counting())));
                        report.put("rateLimitedHot", rateLimited);
                        var throttleReasons = throttleReasons();
                        var admissionRejections = admissionRejections();
                        if (finalHotApiMetrics != null) {
                                finalHotApiMetrics.throttles.forEach((key, count) -> throttleReasons.merge(key,
                                                count - initialHotApiMetrics.throttles.get(key), Long::sum));
                                finalHotApiMetrics.admissionRejections.forEach((key, count) -> admissionRejections.merge(key,
                                                count - initialHotApiMetrics.admissionRejections.get(key), Long::sum));
                        }
                        report.put("queueThrottleReasons", counterDeltas(throttleReasons, initialThrottleReasons));
                        report.put("claimAdmissionRejectionsByScope",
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
                                                                                        java.util.stream.Collectors
                                                                                                        .counting()))
                                                        .values()
                                                        .stream()
                                                        .mapToLong(Long::longValue)
                                                        .max()
                                                        .orElse(0));
                        report.put("issued", issued);
                        report.put("soldOut", rejected);
                        report.put("pendingOrUnknown", unresolved);
                        report.put(
                                        "decidedWithoutReceipt",
                                        hotSamples.stream()
                                                        .filter(s -> !s.valid && byUser.containsKey(s.user))
                                                        .count());
                        report.put("missingAccepted", missingAccepted);
                        report.put("requestToVoucherP95Ms", p95(terminalMs));
                        report.put("committedDecisionSamples", committedDecisionSamples);
                        report.put("committedDrainMs", unresolved == 0 && missingAccepted == 0 ? committedDrainMs : null);
                        report.put("committedVoucherSamples", committedVoucherMs.size());
                        report.put("requestToVoucherCommittedP95Ms", committedVoucherMs.size() == issued && issued > 0
                                        ? p95(committedVoucherMs) : null);
                        report.put(
                                        "drainMs",
                                        unresolved == 0 && missingAccepted == 0
                                                        ? Math.max(0, lastDecision - burstEndMs)
                                                        : null);
                        report.put(
                                        "issuedPerSecondIncludingDrain",
                                        issued * 1000.0 / Math.max(1, lastDecision - (startMs + 1000L * surgeStart)));
                        var byFlow = new LinkedHashMap<String, Object>();
                        boolean hotGoal = overload
                                        ? rateLimited > 0 && accepted + rateLimited == hotCount && issued == accepted && decisions.size() == accepted
                                        : issued == hotStock && accepted == hotCount;
                        boolean goals = hotGoal && perWorker.values().stream().allMatch(n -> n > 0)
                                        && committedDrainMs != null && committedDrainMs <= drainSeconds * 1000L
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
                                        if (!sample.valid || view == null)
                                                continue;
                                        var decision = byUser.get(sample.user);
                                        if (!view.matches(decision)) {
                                                mismatch++;
                                                continue;
                                        }
                                        long latency = Math.ceilDiv(view.observedNanos - startNs - sample.event.offset, 1_000_000);
                                        visibleDecisionMs.add(latency);
                                        if (view.voucher != null)
                                                visibleVoucherMs.add(latency);
                                }
                                pollReport.put("requests", polls.durations.size());
                                pollReport.put("initialRetryAfterSeconds", hotSamples.stream()
                                                .filter(Sample::valid)
                                                .collect(java.util.stream.Collectors.groupingBy(
                                                                Sample::retrySeconds, TreeMap::new,
                                                                java.util.stream.Collectors.counting())));
                                pollReport.put("outcomes", new TreeMap<>(polls.outcomes));
                                pollReport.put("peakRequestsPerSecond", polls.requestsBySecond.values().stream()
                                                .mapToLong(Long::longValue).max().orElse(0));
                                pollReport.put("responseP95Ms", p95(new ArrayList<>(polls.durations)));
                                pollReport.put("terminalObserved", polls.terminal.size());
                                pollReport.put("unobservedAccepted", accepted - polls.terminal.size());
                                pollReport.put("mismatchedTerminal", mismatch);
                                pollReport.put("planToVisibleDecisionP95Ms", p95(visibleDecisionMs));
                                pollReport.put("planToVisibleVoucherP95Ms", p95(visibleVoucherMs));
                                pollReport.put("actualSendToVisibleVoucherP95Ms", delivery.actualSendToVisible().p95Ms());
                                pollReport.put("detailResponses", polls.details.size());
                                pollReport.put("detailEndpointRequests", polls.detailRequests.sum());
                                pollReport.put("detailsVerified", delivery.detailsVerified());
                                pollReport.put("detailsMismatched", delivery.detailsMismatched());
                                report.put("livePolling", pollReport);
                                queryMismatch += mismatch;
                                consistent &= mismatch == 0;
                                goals &= polls.terminal.size() == accepted && polls.outcomes.keySet().stream()
                                                .allMatch(Set.of("FULFILLED", "REJECTED", "QUEUED", "PROCESSING")::contains);
                        }
                        report.put("queryMismatch", queryMismatch);
                        for (String type : plan.stream().map(Event::type).distinct().toList()) {
                                var group = samples.stream().filter(s -> s.event.type.equals(type)).toList();
                                var histogram = new TreeMap<String, Long>();
                                for (Sample s : group)
                                        histogram.merge(s.valid ? "OK" : s.code, 1L, Long::sum);
                                var good = group.stream().filter(Sample::valid).toList();
                                long latency = p95(good.stream().map(s ->
                                                Math.ceilDiv(s.receivedNanos - startNs - s.event.offset, 1_000_000)).toList());
                                byFlow.put(
                                                type,
                                                Map.of(
                                                                "planned", group.size(),
                                                                "sent", group.stream().filter(s -> s.startedMs > 0).count(),
                                                                "valid", good.size(),
                                                                "outcomes", histogram,
                                                                "dispatchP95Ms", p95(good.stream()
                                                                                .map(s -> Math.ceilDiv(s.sentNanos - startNs - s.event.offset, 1_000_000)).toList()),
                                                                "actualSuccessfulP95Ms", p95(good.stream()
                                                                                .map(s -> Math.ceilDiv(s.receivedNanos - s.sentNanos, 1_000_000)).toList()),
                                                                "successfulP95Ms", latency));
                                int target = switch (type) {
                                        case "queued", "read" -> 200;
                                        case "redeem" -> 300;
                                        case "direct" -> 500;
                                        default -> Integer.MAX_VALUE;
                                };
                                long expectedThrottles = overload && type.equals("queued") ? rateLimited : 0;
                                goals &= good.size() + expectedThrottles == group.size() && latency <= target;
                        }
                        if (mixed) {
                                var hotRedemption = samples.stream().filter(s -> s.event.type.equals("redeem") && s.valid)
                                                .filter(s -> inWindow(s.sentNanos, burstStartNs, burstEndNs)).toList();
                                report.put("hotWindowRedemption", Map.of("samples", hotRedemption.size(),
                                                "successfulP95Ms", p95(hotRedemption.stream().map(s ->
                                                                Math.ceilDiv(s.receivedNanos - startNs - s.event.offset, 1_000_000)).toList()),
                                                "actualSuccessfulP95Ms", p95(hotRedemption.stream().map(s ->
                                                                Math.ceilDiv(s.receivedNanos - s.sentNanos, 1_000_000)).toList())));
                                var supplierLatency = new ArrayList<Long>();
                                var supplierStarts = new HashMap<Long, Long>();
                                samples.stream()
                                                .filter(s -> s.event.type.equals("supplier"))
                                                .forEach(s -> supplierStarts.put(s.user, s.plannedMs));
                                boolean matched = true;
                                Map<Long, String> fulfilledSupplier = new HashMap<>();
                                for (var row : jdbc.queryForList(
                                                """
                                                                SELECT o.user_id,o.id,o.request_no,v.supplier_voucher_ref,CAST(UNIX_TIMESTAMP(o.completed_at)*1000 AS SIGNED) AS done_ms
                                                                FROM fulfillment_orders o JOIN user_vouchers v ON v.order_id=o.id WHERE o.campaign_id=?
                                                                """,
                                                supplierCampaign)) {
                                        fulfilledSupplier.put(
                                                        ((Number) row.get("user_id")).longValue(),
                                                        row.get("id").toString());
                                        var ref = remote.get(row.get("request_no").toString());
                                        matched &= ref != null
                                                        && ref.voucherRef().equals(row.get("supplier_voucher_ref"));
                                        long completed = ((Number) row.get("done_ms")).longValue();
                                        Long planned = supplierStarts.get(((Number) row.get("user_id")).longValue());
                                        if (databaseClock.valid() && planned != null && databaseClock.latest(completed) >= planned)
                                                supplierLatency.add(databaseClock.latest(completed) - planned);
                                }
                                var bank = accounting.inspect(fixture);
                                Map<Long, String> localVouchers = facts(
                                                "SELECT user_id,id FROM user_vouchers WHERE campaign_id=?", direct);
                                Map<Long, String> redemptionReceipts = facts(
                                                """
                                                                SELECT v.user_id,r.id FROM user_vouchers v JOIN redemption_records r ON r.voucher_id=v.id
                                                                WHERE v.campaign_id=? AND r.store_id=v.store_id
                                                                """,
                                                fixture);
                                long mismatch = samples.stream()
                                                .filter(Sample::valid)
                                                .filter(
                                                                s -> switch (s.event.type) {
                                                                        case "direct" ->
                                                                                !Objects.equals(
                                                                                                s.resourceId,
                                                                                                localVouchers.get(
                                                                                                                s.user));
                                                                        case "supplier" ->
                                                                                !Objects.equals(
                                                                                                s.resourceId,
                                                                                                fulfilledSupplier.get(
                                                                                                                s.user));
                                                                        case "redeem" ->
                                                                                !Objects.equals(
                                                                                                s.resourceId,
                                                                                                redemptionReceipts.get(
                                                                                                                s.user));
                                                                        default -> false;
                                                                })
                                                .count();
                                matched &= remote.size() - remoteBefore == fulfilledSupplier.size();
                                report.put("missingOrMismatchedBusinessFacts", mismatch);
                                consistent &= matched
                                                && bank.consistent()
                                                && mismatch == 0
                                                && accounting.inspect(direct).consistent()
                                                && accounting.inspect(supplierCampaign).consistent();
                                report.put("supplierRequestToVoucherP95Ms", p95(supplierLatency));
                                report.put("supplierVouchersMatched", matched);
                                report.put("redemptions", bank.redemptionCount());
                                goals &= supplierLatency.size() == 2 * mixedSeconds
                                                && p95(supplierLatency) <= 2000
                                                && bank.redemptionCount() == 10 * mixedSeconds;
                        }
                        report.put("flows", byFlow);
                        boolean allPlannedCompleted = samples.size() == plan.size() && samples.stream().allMatch(Sample::valid)
                                        && accepted == hotCount && decisions.size() == hotCount && consistent
                                        && committedDecisionSamples == hotCount && allDecisionsCaptured;
                        boolean allPlannedIssued = allPlannedCompleted && !soldout && issued == hotCount
                                        && hotCount > 0 && committedVoucherMs.size() == hotCount;
                        boolean committedWithin5s = allPlannedIssued && p95(committedVoucherMs) <= 5000;
                        boolean drainedWithin5s = allPlannedCompleted && committedDrainMs != null && committedDrainMs <= 5000;
                        report.put("voucherCommittedP95Within5s", committedWithin5s);
                        boolean committedWithin3s = allPlannedIssued && qualifies(delivery);
                        report.put("voucherCommittedP95Within3s", committedWithin3s);
                        report.put("allDecisionsDrainedWithin5s", drainedWithin5s);
                        report.put("consistent", consistent);
                        if (monitoring.isDone())
                                monitoring.get();
                        monitoring.cancel(false);
                        report.put("peakTrackedPending", peakPending.get());
                        report.put("maxObservedOldestAgeMs", oldestAge.get());
                        boolean sustained = burstSeconds >= 60 && !soldout && !overload;
                        boolean sustainedThroughputMet = false;
                        if (sustained) {
                                var interval = throughputSegment(10, burstSeconds - 20, burstStartMs, burstStartNs, sentHot,
                                                byUser, committed, commitClock, databaseClock, pendingSamples);
                                long expectedCommitted = (long) interval.durationSeconds * burstRate;
                                sustainedThroughputMet = commitClock.valid() && allPlannedIssued && interval.committed >= expectedCommitted
                                                && interval.outstandingAtEnd <= interval.outstandingAtStart;
                                report.put("sustainedInterval", interval);
                                report.put("sustainedRequiredCommits", expectedCommitted);
                                report.put("sustainedThroughputMet", sustainedThroughputMet);
                                report.put("sustainedOutstandingBasis", "minimum outstanding at start, maximum at end using commit bounds");
                        }
                        var segments = new ArrayList<ThroughputSegment>();
                        var cohorts = new ArrayList<ClaimDeliveryEvidence.Cohort>();
                        for (int second = 0; second < hotDurationSeconds; second += 10) {
                                int duration = Math.min(10, hotDurationSeconds - second);
                                segments.add(throughputSegment(second, duration, burstStartMs, burstStartNs, sentHot,
                                                byUser, committed, commitClock, databaseClock, pendingSamples));
                                cohorts.add(ClaimDeliveryEvidence.summarize(arrivals, burstStartMs, second, duration));
                        }
                        report.put("hotThroughputSegments", segments);
                        report.put("hotArrivalCohorts", cohorts);
                        if (!soldout && !overload) {
                                goals &= LIVE_POLL && strictHotWindowMet && committedWithin3s && drainedWithin5s;
                                goals &= cohorts.stream().allMatch(QueuedClaimLoadCheck::qualifies);
                                goals &= !sustained || sustainedThroughputMet;
                        }
                        report.put("twoSecondTargetMet", consistent && goals && commitClock.valid() && databaseClock.valid()
                                        && delivery.withinTwoSeconds() && cohorts.stream().allMatch(ClaimDeliveryEvidence.Cohort::withinTwoSeconds));
                        report.put("targetMet", consistent && goals);
                        report.put(
                                        "peakAcceptedPerSecond",
                                        hotSamples.stream()
                                                        .filter(Sample::valid)
                                                        .collect(
                                                                        java.util.stream.Collectors.groupingBy(
                                                                                        s -> (s.responseMs - startMs)
                                                                                                        / 1000,
                                                                                        java.util.stream.Collectors
                                                                                                        .counting()))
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
                        String evidenceName = "%s-%s-%d.jsonl".formatted(reportPath.getFileName(), scenario, round);
                        try (var writer = Files.newBufferedWriter(reportPath.resolveSibling(evidenceName))) {
                                for (var arrival : arrivals) {
                                        writer.write(json.writeValueAsString(arrival));
                                        writer.newLine();
                                }
                        }
                        report.put("hotArrivalEvidence", evidenceName);
                        return report;
                }
        }

        private List<Decision> decisionsFor(long campaign) {
                return jdbc.query("""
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
                                (rs, i) -> new Decision(rs.getLong(1), rs.getString(2), rs.getString(3), rs.getString(4), rs.getString(5),
                                                rs.getLong(6), rs.getLong(7), rs.getBoolean(8), rs.getString(9), rs.getLong(10), rs.getString(11)),
                                campaign);
        }

        private static String resultProtocol() {
                String protocol = WAIT_FOR_RESULT ? "wait" : LIVE_POLL ? "poll" : "verify-after-run";
                return INCLUDE_VOUCHER ? protocol + "-with-voucher" : protocol;
        }

        private static void awaitArrival(long due) throws InterruptedException {
                // Windows can round a sub-millisecond park to a 15 ms tick, bunching Redis admissions.
                long spinNanos = TimeUnit.MILLISECONDS.toNanos(2);
                long remaining;
                while ((remaining = due - System.nanoTime()) > 0) {
                        if (remaining > spinNanos)
                                Thread.sleep(Duration.ofNanos(remaining - spinNanos));
                        else
                                Thread.onSpinWait();
                }
        }

        private static void add(List<Event> plan, String type, int rate, int count, int startSeconds) {
                for (int i = 0; i < count; i++)
                        plan.add(
                                        new Event(
                                                        type,
                                                        i,
                                                        TimeUnit.SECONDS.toNanos(startSeconds)
                                                                        + i * 1_000_000_000L / rate));
        }

        private static boolean inWindow(long timestamp, long start, long end) {
                return timestamp >= start && timestamp < end;
        }

        private static boolean qualifies(ClaimDeliveryEvidence.Cohort cohort) {
                return cohort.planned() > 0 && cohort.planned() == cohort.sent() && cohort.planned() == cohort.accepted()
                                && cohort.missingCommit() == 0 && cohort.missingVisible() == 0 && cohort.invalidTimeline() == 0
                                && cohort.issuedWithin3s() * 100L >= cohort.planned() * 95L
                                && cohort.actualSendToCommit().p95Ms() <= 3000 && cohort.planToCommit().p95Ms() <= 3000;
        }

        private static List<ClaimDeliveryEvidence.Arrival> deliveryEvidence(List<Sample> samples, Map<Long, Decision> decisions,
                        Map<Long, Long> committed, CommitClockEvidence.Bounds commitClock, CommitClockEvidence.Bounds databaseClock,
                        LivePolls polls, long roundStartNanos, ClientClock clientClock, long campaignId) {
                return samples.stream().map(sample -> {
                        var decision = decisions.get(sample.user);
                        var visible = polls.terminal.get(sample.user);
                        var detail = polls.details.get(sample.user);
                        long scheduled = roundStartNanos + sample.event.offset;
                        boolean matched = decision != null && decision.usableAndOwned && Objects.equals(sample.claimId, decision.claimId);
                        Long visibleNanos = visible != null && visible.matches(decision) && decision.voucher != null
                                        ? visible.observedNanos : null;
                        Long detailMs = detail != null && detail.observedNanos != null ? clientClock.millis(detail.observedNanos) : null;
                        String detailOutcome = detail == null ? "DETAIL_NOT_OBSERVED"
                                        : detail.verify(decision, campaignId, detailMs == null ? 0 : detailMs);
                        if (detail != null && visibleNanos == null) detailOutcome = "DETAIL_MISMATCH";
                        Long windowDetailNanos = detail == null || detail.observedNanos == null || visibleNanos == null
                                        ? null : detail.observedNanos - scheduled;
                        Long workerTimestamp = committed.get(sample.user);
                        return new ClaimDeliveryEvidence.Arrival(sample.user, sample.claimId, sample.plannedMs,
                                        sample.startedMs == 0 ? null : sample.startedMs,
                                        sample.responseMs == 0 ? null : sample.responseMs, sample.status, sample.code, sample.valid,
                                        decision == null ? null : decision.order, decision == null ? null : decision.voucher,
                                        matched, workerTimestamp == null || !commitClock.valid() ? null : commitClock.latest(workerTimestamp),
                                        visibleNanos == null ? null : clientClock.millis(visibleNanos),
                                        polls.requestsByUser.getOrDefault(sample.user, 0), sample.startedMs == 0 ? null : sample.sentNanos - scheduled,
                                        decision == null || !databaseClock.valid() ? null : databaseClock.earliest(decision.decidedMs),
                                        detailMs, detailOutcome, sample.valid ? sample.receivedNanos - scheduled : null,
                                        visibleNanos == null ? null : visibleNanos - scheduled, windowDetailNanos, workerTimestamp);
                }).toList();
        }

        private static ThroughputSegment throughputSegment(int second, int durationSeconds, long hotStart, long hotStartNanos,
                        List<Sample> sent, Map<Long, Decision> byUser, Map<Long, Long> committed,
                        CommitClockEvidence.Bounds commitClock, CommitClockEvidence.Bounds databaseClock,
                        Iterable<PendingSample> pendingSamples) {
                long start = hotStart + second * 1000L;
                long end = start + durationSeconds * 1000L;
                long startNanos = hotStartNanos + TimeUnit.SECONDS.toNanos(second);
                long endNanos = startNanos + TimeUnit.SECONDS.toNanos(durationSeconds);
                long sentCount = 0, acceptedCount = 0, committedCount = 0;
                long outstandingAtStart = 0, outstandingAtEnd = 0;
                for (Sample sample : sent) {
                        if (inWindow(sample.sentNanos, startNanos, endNanos))
                                sentCount++;
                        if (sample.valid && inWindow(sample.responseMs, start, end))
                                acceptedCount++;
                        Decision decision = byUser.get(sample.user);
                        Long committedAt = committed.get(sample.user);
                        Long lowerCommit = decision != null && databaseClock.valid() ? databaseClock.earliest(decision.decidedMs) : null;
                        Long upperCommit = committedAt != null && commitClock.valid() ? commitClock.latest(committedAt) : null;
                        if (decision != null && decision.usableAndOwned && lowerCommit != null && upperCommit != null
                                        && lowerCommit <= upperCommit && lowerCommit >= start && upperCommit < end)
                                committedCount++;
                        if (sample.valid && sample.responseMs < start && lowerCommit != null && lowerCommit >= start)
                                outstandingAtStart++;
                        if (sample.valid && sample.responseMs < end && (upperCommit == null || upperCommit >= end))
                                outstandingAtEnd++;
                }
                long peakPending = 0, maxOldestAge = 0;
                for (PendingSample sample : pendingSamples) {
                        if (inWindow(sample.sampledMs, start, end)) {
                                peakPending = Math.max(peakPending, sample.pending);
                                maxOldestAge = Math.max(maxOldestAge, sample.oldestAgeMs);
                        }
                }
                return new ThroughputSegment(second, durationSeconds, sentCount, acceptedCount, committedCount,
                                outstandingAtStart, outstandingAtEnd, peakPending, maxOldestAge);
        }

        private PendingSample samplePending(long campaign) {
                if (SQL_INBOX) {
                        return jdbc.queryForObject("""
                                        SELECT COUNT(*) AS count_pending,
                                               COALESCE(TIMESTAMPDIFF(MICROSECOND, MIN(accepted_at), UTC_TIMESTAMP(3)) DIV 1000, 0) AS oldest_ms
                                        FROM claim_inbox WHERE campaign_id=? AND status='PENDING'
                                        """, (r, i) -> new PendingSample(System.currentTimeMillis(), r.getLong("count_pending"),
                                                Math.max(0, r.getLong("oldest_ms"))), campaign);
                }
                String key = "vf:{claim-queue}:accepted";
                var oldest = redis.opsForZSet().rangeWithScores(key, 0, 0);
                long pending = redis.opsForZSet().zCard(key);
                long now = System.currentTimeMillis();
                long age = oldest == null || oldest.isEmpty() ? 0
                        : Math.max(0, now - oldest.iterator().next().getScore().longValue());
                return new PendingSample(now, pending, age);
        }

        private InboxAudit inboxAudit(long campaign) {
                return jdbc.queryForObject("""
                                SELECT COUNT(*) AS rows_total,
                                       COUNT(CASE WHEN i.status='PENDING' THEN 1 END) AS pending,
                                       (SELECT COUNT(*) FROM claim_inbox_slots s WHERE s.campaign_id=? AND s.occupied=TRUE) AS occupied,
                                       COUNT(CASE WHEN r.claim_id IS NULL THEN 1 END) AS missing_decision
                                FROM claim_inbox i
                                LEFT JOIN claim_results r ON r.claim_id=i.claim_id AND r.campaign_id=i.campaign_id AND r.user_id=i.user_id
                                WHERE i.campaign_id=?
                                """, (r, j) -> new InboxAudit(r.getLong("rows_total"), r.getLong("pending"), r.getLong("occupied"),
                                        r.getLong("missing_decision")), campaign, campaign);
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
                        var counter = metrics.find("voucherflow.admission.requests")
                                        .tags("scope", scope, "outcome", "rejected").counter();
                        if (counter != null)
                                rejected.put(scope, (long) counter.count());
                }
                return rejected;
        }

        private static Map<String, Long> counterDeltas(Map<String, Long> current, Map<String, Long> previous) {
                current.replaceAll((key, count) -> count - previous.getOrDefault(key, 0L));
                current.values().removeIf(n -> n == 0);
                return current;
        }

        private Sample execute(
                        Event e, long planned, ClientClock clientClock, long hot, long direct, long partner, List<Coupon> cards) {
                long started = 0;
                long sentNanos = 0;
                int i = e.index;
                var account = users.get(i % users.size());
                try {
                        long id = switch (e.type) {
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
                                request = e.type.equals("read")
                                                ? request(account, "/api/me/vouchers/" + card.id, null, Map.of())
                                                : request(
                                                                clerk,
                                                                "/api/clerk/redemptions",
                                                                "{\"code\":\"" + card.code + "\"}",
                                                                Map.of());
                        } else {
                                int targetPort = e.type.equals("queued") ? hotPort() : storePort();
                                request = request(targetPort, account, "/api/campaigns/" + id + "/claim", "", Map.of());
                        }
                        sentNanos = System.nanoTime();
                        started = clientClock.millis(sentNanos);
                        var response = send(request);
                        long received = clientClock.millis(response.receivedNanos);
                        var data = response.body.path("data");
                        boolean valid = response.body.path("code").asString("").equals("OK")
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
                                        data.path("ticket").asString(null), data.path("resultWaitUrl").asString(null),
                                        response.retrySeconds, sentNanos, response.receivedNanos);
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
                                        ex.getClass().getSimpleName(),
                                        null,
                                        null,
                                        null, null, 0, sentNanos, receivedNanos);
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
                                                                var reply = call(resultPort(),
                                                                                users.get(s.event.index),
                                                                                "/api/me/claims/" + s.claimId,
                                                                                null,
                                                                                Map.of("X-Claim-Ticket", s.ticket));
                                                                JsonNode result = reply.body.path("data");
                                                                if (reply.status != 200 || !"OK".equals(reply.body.path("code").asString(""))
                                                                                || d == null
                                                                                || !s.claimId.equals(result
                                                                                                .path("claimId")
                                                                                                .asString("")))
                                                                        return false;
                                                                return d.voucher != null
                                                                                ? d.usableAndOwned && d.order.equals(result.path("orderId").asString(""))
                                                                                                && "FULFILLED".equals(result
                                                                                                .path("status")
                                                                                                .asString(""))
                                                                                                && d.voucher.equals(
                                                                                                                result.path("voucherId")
                                                                                                                                .asString(""))
                                                                                : "REJECTED".equals(result
                                                                                                .path("status")
                                                                                                .asString(""))
                                                                                                && Objects.equals(
                                                                                                                d.rejection,
                                                                                                                result.path("reason")
                                                                                                                                .asString(null));
                                                        });
                        long mismatches = 0;
                        for (var f : pool.invokeAll(calls)) {
                                try {
                                        if (!f.get())
                                                mismatches++;
                                } catch (ExecutionException ex) {
                                        mismatches++;
                                }
                        }
                        return mismatches;
                }
        }

        private List<Coupon> seedCards(long campaign, int count) throws Exception {
                try (var pool = Executors.newFixedThreadPool(8)) {
                        List<Callable<Object>> tasks = new ArrayList<>();
                        for (int i = 0; i < count; i++) {
                                long user = users.get(i).id;
                                tasks.add(
                                                () -> tx.execute(
                                                                s -> claims.createForUserInCurrentTransaction(
                                                                                campaign, user)));
                        }
                        for (var f : pool.invokeAll(tasks))
                                f.get();
                }
                return jdbc.query(
                                "SELECT id,redemption_code FROM user_vouchers WHERE campaign_id=? ORDER BY user_id",
                                (r, i) -> new Coupon(r.getLong(1), r.getString(2)),
                                campaign);
        }

        private long campaign(int stock, String mode, boolean partner) {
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

        private QueuedFixture queuedCampaign(int stock) throws Exception {
                if (!UNIT_POOL) return new QueuedFixture(campaign(stock, "QUEUED", false), 0, 0);
                var now = Instant.now();
                var draftBody = json.createObjectNode()
                                .put("name", UUID.randomUUID().toString()).put("totalStock", stock)
                                .put("startAt", now.minusSeconds(60).toString()).put("endAt", now.plusSeconds(7200).toString())
                                .put("redeemEndAt", now.plusSeconds(86400).toString()).put("fulfillmentMode", "LOCAL")
                                .put("claimMode", "QUEUED").put("claimEngineVersion", 2).put("storeId", testStoreId())
                                .put("redeemableItem", "Coffee").put("usageRules", "In store");
                if (SQL_INBOX) draftBody.put("claimDispatch", "SQL_INBOX");
                var created = call(admin, "/api/admin/campaigns", json.writeValueAsString(draftBody), Map.of());
                assertThat(created.status).as("Unit-pool draft: %s", created.body).isEqualTo(201);
                long id = created.body.path("data").path("id").asLong();
                var published = call(admin, "/api/admin/campaigns/" + id + "/publish", "", Map.of());
                assertThat(published.status).as("Unit-pool publish: %s", published.body).isEqualTo(200);
                assertThat(published.body.path("data").path("status").asString()).isEqualTo("ACTIVE");
                assertThat(published.body.path("data").path("claimDispatch").asString())
                                .isEqualTo(SQL_INBOX ? "SQL_INBOX" : "BROKER");
                assertThat(count("SELECT claim_engine_version FROM campaigns WHERE id=?", id)).isEqualTo(2);
                long available = count("SELECT COUNT(*) FROM stock_units WHERE campaign_id=? AND is_available=1", id);
                long remaining = count("SELECT COALESCE(SUM(remaining_quota),0) FROM stock_unit_quotas WHERE campaign_id=?", id);
                long capacity = (long) unitPoolTarget * Integer.getInteger("vf.load.buckets", 8);
                assertThat(available).isPositive().isLessThanOrEqualTo(capacity);
                assertThat(remaining + available).isEqualTo(stock);
                assertThat(count("SELECT COUNT(*) FROM fulfillment_orders WHERE campaign_id=?", id)).isZero();
                assertThat(count("SELECT COUNT(*) FROM user_vouchers WHERE campaign_id=?", id)).isZero();
                assertThat(count("SELECT COUNT(*) FROM claim_results WHERE campaign_id=?", id)).isZero();
                return new QueuedFixture(id, available, remaining);
        }

        private List<Account> accounts(int size) throws Exception {
                final int batchSize = 500;
                for (int base = 0; base < size; base += batchSize) {
                        var names = new Object[Math.min(batchSize, size - base)];
                        for (int i = 0; i < names.length; i++)
                                names[i] = "queue-load-" + (base + i);
                        var values = String.join(",", Collections.nCopies(names.length, "(?,'fixture','USER')"));
                        jdbc.update("INSERT INTO users(username,password_hash,role) VALUES " + values, names);
                }
                var ids = jdbc.queryForList(
                                "SELECT id FROM users WHERE username LIKE 'queue-load-%' ORDER BY id",
                                Long.class);
                try (var pool = Executors.newFixedThreadPool(16)) {
                        List<Callable<Account>> tasks = new ArrayList<>();
                        for (long id : ids)
                                tasks.add(() -> account(id, "queue-" + id, Role.USER, sessions));
                        var result = new ArrayList<Account>();
                        for (var f : pool.invokeAll(tasks))
                                result.add(f.get());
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
                String cookie = "SESSION="
                                + Base64.getEncoder()
                                                .encodeToString(session.getId().getBytes(StandardCharsets.UTF_8));
                var csrf = call(new Account(id, cookie, ""), "/api/auth/csrf", null, Map.of());
                assertThat(csrf.status).isEqualTo(200);
                return new Account(id, cookie, csrf.body.path("data").path("token").asString());
        }

        private Response call(Account a, String path, String body, Map<String, String> headers)
                        throws Exception {
                return call(port, a, path, body, headers);
        }

        private Response call(int targetPort, Account a, String path, String body, Map<String, String> headers)
                        throws Exception {
                return send(request(targetPort, a, path, body, headers));
        }

        private int hotPort() {
                return hotApiPort == 0 ? port : hotApiPort;
        }

        private int resultPort() {
                return resultApiPort == 0 ? hotPort() : resultApiPort;
        }

        private int storePort() {
                return storeApiPort == 0 ? port : storeApiPort;
        }

        private HttpRequest request(Account a, String path, String body, Map<String, String> headers) {
                return request(storePort(), a, path, body, headers);
        }

        private HttpRequest request(int targetPort, Account a, String path, String body, Map<String, String> headers) {
                var req = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + targetPort + path))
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
                var reply = http.send(request, HttpResponse.BodyHandlers.ofString());
                long receivedNanos = System.nanoTime();
                var body = reply.body().isEmpty() ? json.createObjectNode() : json.readTree(reply.body());
                return new Response(reply.statusCode(), body, reply.headers()
                                .firstValueAsLong("Retry-After").orElse(1), receivedNanos);
        }

        private HttpServer startSupplier() throws Exception {
                var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
                server.createContext(
                                "/supplier/fulfillments",
                                exchange -> {
                                        try (exchange) {
                                                SupplierProtocol.Result result;
                                                if (exchange.getRequestMethod().equals("POST")) {
                                                        var request = json.readValue(
                                                                        exchange.getRequestBody(),
                                                                        SupplierProtocol.IssueRequest.class);
                                                        result = remote.computeIfAbsent(
                                                                        request.requestNo(),
                                                                        k -> new SupplierProtocol.Result(
                                                                                        k,
                                                                                        request.productCode(),
                                                                                        request.subjectRef(),
                                                                                        "SUCCEEDED",
                                                                                        1L,
                                                                                        "bench-" + k));
                                                } else {
                                                        var path = exchange.getRequestURI().getPath();
                                                        result = remote.get(path.substring(path.lastIndexOf('/') + 1));
                                                        if (result == null)
                                                                result = new SupplierProtocol.Result(
                                                                                null, null, null, "NOT_FOUND", null,
                                                                                null);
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
                if (samples.isEmpty())
                        return -1;
                var sorted = new ArrayList<>(samples);
                Collections.sort(sorted);
                return sorted.get((int) Math.ceil(sorted.size() * 0.95) - 1);
        }
}

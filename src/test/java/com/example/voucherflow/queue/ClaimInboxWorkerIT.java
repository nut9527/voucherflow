package com.example.voucherflow.queue;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.example.voucherflow.campaign.CampaignDtos.DraftRequest;
import com.example.voucherflow.campaign.CampaignService;
import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.campaign.model.ClaimMode;
import com.example.voucherflow.campaign.model.FulfillmentMode;
import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.identity.LoginPrincipal;
import com.example.voucherflow.identity.model.Role;
import com.example.voucherflow.inventory.StockUnitPool;
import com.example.voucherflow.queue.mapper.ClaimInboxAdmissionMapper;
import com.example.voucherflow.queue.mapper.ClaimInboxAdmissionMapper.Owner;
import com.example.voucherflow.queue.mapper.ClaimInboxAdmissionMapper.ReceiptRow;
import com.example.voucherflow.reconciliation.LocalReconciliationService;
import com.example.voucherflow.reconciliation.LocalStats.Finding;
import com.example.voucherflow.support.MySqlIntegrationTest;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.SimpleJdbcInsert;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.context.WebApplicationContext;
import org.springframework.web.util.ContentCachingResponseWrapper;

@TestPropertySource(
        properties = {
            "voucherflow.inventory.local-buckets=1",
            "voucherflow.inventory.unit-pool-low-water=1",
            "voucherflow.inventory.unit-pool-target=2",
            "voucherflow.inventory.unit-pool-publication-enabled=true",
            "voucherflow.messaging.inbox-producer-enabled=true",
            "voucherflow.messaging.inbox-route-enabled=true",
            "voucherflow.messaging.inbox-sellout-enabled=true",
            "voucherflow.messaging.ticket-secret=inbox-worker-test-secret-at-least-32-bytes",
            "voucherflow.messaging.inbox-capacity-per-campaign=2"
        })
class ClaimInboxWorkerIT extends MySqlIntegrationTest {
    @Autowired private CampaignService campaigns;
    @Autowired private ClaimInboxAdmission admission;
    @Autowired private ClaimInboxProcessor processor;
    @Autowired private ClaimDecisions decisions;
    @Autowired private TransactionTemplate transaction;

    @Test
    void ownerPairsAndSealedMarkersComeFromOneReadWithoutCrossCampaignMatches(
            @Autowired ClaimInboxAdmissionMapper receipts) {
        long sealed = publish(1), open = publish(2);
        long first = user(), second = user();
        var issued = admission.submit(sealed, first);
        assertThat(processor.process(sealed, 1)).isOne();
        admission.submit(sealed, second);
        assertThat(processor.process(sealed, 1)).isOne();
        var pending = admission.submit(open, second);

        // 未查询 (sealed, second)，不能因另一个活动查询了这位用户就带出其历史收据。
        var owners =
                List.of(new Owner(sealed, first), new Owner(open, first), new Owner(open, second));
        assertThat(receipts.receiptsAndSellouts(owners, List.of(sealed, open)))
                .containsExactlyInAnyOrder(
                        new ReceiptRow(sealed, first, issued.toString()),
                        new ReceiptRow(open, second, pending.toString()),
                        new ReceiptRow(sealed, null, null));
        assertThat(receipts.receiptsAndSellouts(List.of(new Owner(open, first)), List.of(open)))
                .isEmpty();
        assertThat(processor.process(open, 1)).isOne();
    }

    @Test
    void rollbackCannotPublishSelloutAndThrottledRetriesRecoverPendingAndDoneReceipts() {
        long campaign = publish(1);
        long owner = user(), rejected = user(), pending = user(), newcomer = user();
        UUID issued = admission.submit(campaign, owner);
        assertThat(processor.process(campaign, 1)).isOne();
        UUID refused = admission.submit(campaign, rejected);
        assertThat(
                        jdbc.update(
                                "UPDATE claim_inbox_slots SET occupied=0 WHERE campaign_id=? AND occupied=1",
                                campaign))
                .isOne();
        assertThatThrownBy(() -> processor.process(campaign, 1))
                .isInstanceOf(IllegalStateException.class);
        assertThat(count("claim_inbox_sellouts", "1=1", campaign)).isZero();
        assertThat(admission.recoverAfterThrottle(campaign, newcomer)).isFalse();
        assertThat(admission.sealed(campaign)).isFalse();
        assertThat(
                        jdbc.update(
                                """
                UPDATE claim_inbox_slots s JOIN claim_inbox i ON i.campaign_id=s.campaign_id AND i.slot_id=s.slot_id
                SET s.occupied=1 WHERE i.claim_id=?
                """,
                                refused.toString()))
                .isOne();
        UUID waiting = admission.submit(campaign, pending);
        assertThat(
                        jdbc.update(
                                "UPDATE claim_inbox SET available_at=UTC_TIMESTAMP(3)+INTERVAL 1 MINUTE WHERE claim_id=?",
                                waiting.toString()))
                .isOne();
        assertThat(processor.process(campaign, 1)).isOne();
        assertThat(count("claim_inbox_sellouts", "1=1", campaign)).isOne();
        assertThat(admission.recoverAfterThrottle(campaign, pending)).isTrue();
        assertThat(admission.sealed(campaign)).isTrue();
        assertThat(admission.submit(campaign, owner)).isEqualTo(issued);
        assertThat(admission.submit(campaign, rejected)).isEqualTo(refused);
        assertThat(admission.submit(campaign, pending)).isEqualTo(waiting);
        assertThat(admission.previouslyAccepted(campaign, newcomer)).isFalse();
        assertThatThrownBy(() -> admission.submit(campaign, newcomer))
                .isInstanceOfSatisfying(
                        BusinessException.class,
                        error -> assertThat(error.code()).isEqualTo(ErrorCode.OUT_OF_STOCK));
        assertThatThrownBy(() -> admission.recoverAfterThrottle(campaign, newcomer))
                .isInstanceOfSatisfying(
                        BusinessException.class,
                        error -> assertThat(error.code()).isEqualTo(ErrorCode.OUT_OF_STOCK));
        assertThat(
                        jdbc.update(
                                "UPDATE claim_inbox SET available_at=UTC_TIMESTAMP(3) WHERE claim_id=?",
                                waiting.toString()))
                .isOne();
        assertThat(processor.process(campaign, 1)).isOne();
        assertThat(count("claim_inbox", "status='DONE'", campaign)).isEqualTo(3);
        assertThat(count("claim_inbox_slots", "occupied=1", campaign)).isZero();
        assertThat(count("claim_results", "rejection='OUT_OF_STOCK'", campaign)).isEqualTo(2);
        assertThat(count("user_vouchers", "1=1", campaign)).isOne();
    }

    @Test
    void skippedLockedUnitAndUnallocatedQuotaDoNotProveSellout(@Autowired StockUnitPool stock) {
        long campaign = publish(3);
        admission.submit(campaign, user());
        assertThat(processor.process(campaign, 1)).isOne();
        admission.submit(campaign, user());
        assertThat(processor.process(campaign, 1)).isOne();
        admission.submit(campaign, user());
        assertThat(processor.process(campaign, 1)).isZero();
        assertThat(count("claim_inbox_sellouts", "1=1", campaign)).isZero();
        assertThat(stock.replenish(campaign, 0, UUID.randomUUID())).isOne();
        jdbc.update(
                "UPDATE claim_inbox SET available_at=UTC_TIMESTAMP(3) WHERE campaign_id=? AND status='PENDING'",
                campaign);
        transaction.executeWithoutResult(
                tx -> {
                    jdbc.queryForObject(
                            "SELECT unit_no FROM stock_units WHERE campaign_id=? AND is_available=1 FOR UPDATE",
                            Long.class,
                            campaign);
                    assertThat(processor.process(campaign, 1)).isZero();
                });
        assertThat(count("claim_inbox_sellouts", "1=1", campaign)).isZero();
        await().atMost(Duration.ofSeconds(3)).until(() -> processor.process(campaign, 1) == 1);
        assertThat(count("user_vouchers", "1=1", campaign)).isEqualTo(3);
        admission.submit(campaign, user());
        assertThat(processor.process(campaign, 1)).isOne();
        assertThatThrownBy(() -> admission.submit(campaign, user()))
                .isInstanceOfSatisfying(
                        BusinessException.class,
                        error -> assertThat(error.code()).isEqualTo(ErrorCode.OUT_OF_STOCK));
        assertThat(count("claim_inbox", "1=1", campaign)).isEqualTo(4);
    }

    @Test
    void pendingMetricsIncludeDelayedRetriesAndCountOnlyCommittedDecisions(
            @Autowired ClaimQueueMetrics sampler, @Autowired MeterRegistry metrics) {
        var pending = metrics.get("vf.claim.channel.pending").tag("dispatch", "SQL_INBOX").gauge();
        var oldest =
                metrics.get("vf.claim.channel.oldest.pending.seconds")
                        .tag("dispatch", "SQL_INBOX")
                        .gauge();
        var committed =
                metrics.get("vf.claim.channel.committed").tag("dispatch", "SQL_INBOX").counter();
        double before = committed.count();
        long campaign = publish(2);
        UUID claim = admission.submit(campaign, user());
        assertThat(
                        jdbc.update(
                                """
                UPDATE claim_inbox SET accepted_at=UTC_TIMESTAMP(3) - INTERVAL 5 SECOND,
                    available_at=UTC_TIMESTAMP(3) + INTERVAL 1 MINUTE WHERE claim_id=?
                """,
                                claim.toString()))
                .isOne();
        assertThat(processor.process(campaign, 32)).isZero();
        sampler.refresh();
        assertThat(pending.value()).isOne();
        assertThat(oldest.value()).isGreaterThanOrEqualTo(5);
        assertThat(committed.count()).isEqualTo(before);
        assertThat(
                        jdbc.update(
                                "UPDATE claim_inbox SET available_at=UTC_TIMESTAMP(3) WHERE claim_id=?",
                                claim.toString()))
                .isOne();
        assertThat(processor.process(campaign, 32)).isOne();
        assertThat(processor.process(campaign, 32)).isZero();
        sampler.refresh();
        assertThat(pending.value()).isZero();
        assertThat(oldest.value()).isZero();
        assertThat(committed.count()).isEqualTo(before + 1);
    }

    @Test
    void lostReceiptCanBeReadOnlyByTheOwnerWithoutSubmittingAgain(
            @Autowired WebApplicationContext web) throws Exception {
        var mvc = MockMvcBuilders.webAppContextSetup(web).apply(springSecurity()).build();
        long campaign = publish(2);
        long owner = user();
        var self =
                SecurityMockMvcRequestPostProcessors.user(
                        new LoginPrincipal(owner, "owner", Role.USER, null));
        var other =
                SecurityMockMvcRequestPostProcessors.user(
                        new LoginPrincipal(user(), "other", Role.USER, null));
        String path = "/api/me/claims/by-campaign/" + campaign;
        mvc.perform(get(path).with(SecurityMockMvcRequestPostProcessors.anonymous()))
                .andExpect(status().isUnauthorized());
        mvc.perform(post("/api/campaigns/{id}/claim", campaign).with(self))
                .andExpect(status().isForbidden());
        mvc.perform(get(path).with(self))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("NOT_FOUND"))
                .andExpect(header().string("Retry-After", "1"))
                .andExpect(header().string("Cache-Control", "no-store, private"));
        assertThat(count("claim_inbox", "1=1", campaign)).isZero();

        // 在服务端已生成 202、尚未把响应体交给客户端时模拟断连。
        var disconnected =
                MockMvcBuilders.webAppContextSetup(web)
                        .addFilters(
                                (request, response, chain) -> {
                                    var buffered =
                                            new ContentCachingResponseWrapper(
                                                    (HttpServletResponse) response);
                                    chain.doFilter(request, buffered);
                                    assertThat(buffered.getStatus()).isEqualTo(202);
                                    assertThat(buffered.getContentSize()).isPositive();
                                    assertThat(count("claim_inbox", "1=1", campaign)).isOne();
                                    throw new IOException("lost receipt");
                                })
                        .apply(springSecurity())
                        .build();
        assertThatThrownBy(
                        () ->
                                disconnected.perform(
                                        post("/api/campaigns/{id}/claim", campaign)
                                                .with(self)
                                                .with(SecurityMockMvcRequestPostProcessors.csrf())))
                .isInstanceOf(IOException.class)
                .hasMessage("lost receipt");
        String id = ClaimCommand.idFor(campaign, owner).toString();
        mvc.perform(get(path).with(self))
                .andExpect(status().isOk())
                .andExpect(header().string("Retry-After", "1"))
                .andExpect(jsonPath("$.data.claimId").value(id))
                .andExpect(jsonPath("$.data.status").value("QUEUED"));
        mvc.perform(get(path).with(other).param("userId", Long.toString(owner)))
                .andExpect(status().isNotFound());
        assertThat(processor.process(campaign, 24)).isOne();
        mvc.perform(get(path).with(self))
                .andExpect(status().isOk())
                .andExpect(header().doesNotExist("Retry-After"))
                .andExpect(jsonPath("$.data.claimId").value(id))
                .andExpect(jsonPath("$.data.status").value("FULFILLED"))
                .andExpect(jsonPath("$.data.voucherId").isNotEmpty());
        mvc.perform(get(path).with(other)).andExpect(status().isNotFound());
        assertThat(admission.submit(campaign, owner).toString()).isEqualTo(id);
        assertThat(count("claim_inbox", "1=1", campaign)).isOne();
        assertThat(count("user_vouchers", "1=1", campaign)).isOne();
    }

    @Test
    void committedPendingIsOwnerVisibleAndLastUnitSettlesExactlyOneVoucher() {
        long campaign = publish(1);
        long first = user();
        long second = user();
        UUID firstClaim = admission.submit(campaign, first);
        UUID secondClaim = admission.submit(campaign, second);
        assertThat(decisions.find(firstClaim, first))
                .get()
                .extracting(ClaimDecisions.Result::status)
                .isEqualTo("QUEUED");
        assertThat(decisions.find(firstClaim, second)).isEmpty();
        assertThat(count("claim_inbox_slots", "occupied=1", campaign)).isEqualTo(2);
        var routedToBroker =
                new ClaimCommand(campaign, first, Instant.now(), ClaimCommand.UNIT_POOL);
        assertThatThrownBy(() -> decisions.process(routedToBroker))
                .isInstanceOf(IllegalStateException.class);
        assertThat(count("claim_results", "1=1", campaign)).isZero();

        assertThat(processor.process(campaign, 24)).isOne();
        await().atMost(Duration.ofSeconds(3)).until(() -> processor.process(campaign, 24) == 1);

        var results =
                List.of(
                        decisions.find(firstClaim, first).orElseThrow(),
                        decisions.find(secondClaim, second).orElseThrow());
        assertThat(results)
                .extracting(ClaimDecisions.Result::status)
                .containsExactlyInAnyOrder("FULFILLED", "REJECTED");
        assertThat(results)
                .filteredOn(result -> "REJECTED".equals(result.status()))
                .extracting(ClaimDecisions.Result::reason)
                .containsExactly("OUT_OF_STOCK");
        assertThat(count("user_vouchers", "1=1", campaign)).isOne();
        assertThat(count("claim_inbox", "status='DONE'", campaign)).isEqualTo(2);
        assertThat(count("claim_inbox_slots", "occupied=1", campaign)).isZero();
        assertThat(admission.submit(campaign, first)).isEqualTo(firstClaim);
    }

    @Test
    void slotReleaseFailureRollsBackBusinessWritesAndCanBeRetried() {
        long campaign = publish(2);
        long owner = user();
        UUID claim = admission.submit(campaign, owner);
        assertThat(
                        jdbc.update(
                                "UPDATE claim_inbox_slots SET occupied=0 WHERE campaign_id=? AND occupied=1",
                                campaign))
                .isOne();

        assertThatThrownBy(() -> processor.process(campaign, 24))
                .isInstanceOf(IllegalStateException.class);
        assertThat(count("claim_results", "1=1", campaign)).isZero();
        assertThat(count("fulfillment_orders", "1=1", campaign)).isZero();
        assertThat(count("user_vouchers", "1=1", campaign)).isZero();
        assertThat(count("claim_inbox", "status='PENDING'", campaign)).isOne();

        assertThat(
                        jdbc.update(
                                """
                UPDATE claim_inbox_slots s JOIN claim_inbox i ON i.campaign_id=s.campaign_id AND i.slot_id=s.slot_id
                SET s.occupied=1 WHERE i.claim_id=?
                """,
                                claim.toString()))
                .isOne();
        assertThat(processor.process(campaign, 24)).isOne();
        assertThat(decisions.find(claim, owner))
                .get()
                .extracting(ClaimDecisions.Result::status)
                .isEqualTo("FULFILLED");
        assertThat(count("user_vouchers", "1=1", campaign)).isOne();
        assertThat(count("claim_inbox_slots", "occupied=1", campaign)).isZero();
    }

    @Test
    void workerSkipsLockedClaimAndSettlesTheOther() throws Exception {
        long campaign = publish(2);
        long first = user();
        long second = user();
        UUID firstClaim = admission.submit(campaign, first);
        UUID secondClaim = admission.submit(campaign, second);
        var locked = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            var holder =
                    threads.submit(
                            () ->
                                    transaction.executeWithoutResult(
                                            status -> {
                                                jdbc.queryForObject(
                                                        "SELECT claim_id FROM claim_inbox WHERE claim_id=? FOR UPDATE",
                                                        String.class,
                                                        firstClaim.toString());
                                                locked.countDown();
                                                try {
                                                    assertThat(release.await(5, SECONDS)).isTrue();
                                                } catch (InterruptedException interrupted) {
                                                    Thread.currentThread().interrupt();
                                                    throw new AssertionError(interrupted);
                                                }
                                            }));
            try {
                assertThat(locked.await(5, SECONDS)).isTrue();
                assertThat(processor.process(campaign, 24)).isOne();
                assertThat(decisions.find(firstClaim, first))
                        .get()
                        .extracting(ClaimDecisions.Result::status)
                        .isEqualTo("QUEUED");
                assertThat(decisions.find(secondClaim, second))
                        .get()
                        .extracting(ClaimDecisions.Result::status)
                        .isEqualTo("FULFILLED");
            } finally {
                release.countDown();
            }
            holder.get(5, SECONDS);
        }
        assertThat(processor.process(campaign, 24)).isOne();
        assertThat(count("user_vouchers", "1=1", campaign)).isEqualTo(2);
    }

    @Test
    void disabledCampaignFinalizesAcceptedItemsAndReturnsTheirSlots() {
        long campaign = publish(2);
        long owner = user();
        UUID claim = admission.submit(campaign, owner);
        asAdmin(() -> campaigns.disable(campaign));
        assertThat(processor.process(campaign, 24)).isOne();
        assertThat(decisions.find(claim, owner))
                .get()
                .extracting(ClaimDecisions.Result::reason)
                .isEqualTo("CAMPAIGN_DISABLED");
        assertThat(count("user_vouchers", "1=1", campaign)).isZero();
        assertThat(count("claim_inbox_slots", "occupied=1", campaign)).isZero();
    }

    @Test
    void diagnosticsCheckActiveSlotsAndBothSidesOfDecisions(
            @Autowired LocalReconciliationService local) {
        long campaign = publish(2);
        UUID issued = admission.submit(campaign, user());
        assertThat(processor.process(campaign, 1)).isOne();
        UUID pending = admission.submit(campaign, user());
        // 历史 DONE 与当前 PENDING 复用同一槽位，只有后者占用名额。
        assertThat(count("claim_inbox", "slot_id=1", campaign)).isEqualTo(2);
        assertThat(asAdmin(() -> local.diagnostics(campaign)).consistent()).isTrue();
        asAdmin(() -> campaigns.disable(campaign));
        assertThat(processor.process(campaign, 1)).isOne();
        assertThat(asAdmin(() -> local.diagnostics(campaign)).consistent()).isTrue();

        jdbc.update("DELETE FROM claim_results WHERE claim_id=?", pending.toString());
        jdbc.update("DELETE FROM claim_inbox WHERE claim_id=?", issued.toString());
        jdbc.update(
                "UPDATE claim_inbox_slots SET occupied=1 WHERE campaign_id=? AND slot_id=1",
                campaign);
        var report = asAdmin(() -> local.diagnostics(campaign));
        assertThat(report.stats().consistent()).isTrue();
        assertThat(report.consistent()).isFalse();
        assertThat(report.findings())
                .containsExactlyInAnyOrder(
                        new Finding("INBOX_DECISION", 1, pending.toString()),
                        new Finding("ORPHAN_DECISION", 1, issued.toString()),
                        new Finding("INBOX_SLOT", 1, "1"));
    }

    @Test
    void onlyAdminsCanReadDiagnosticsAndSlotNumbersAreStrings(@Autowired WebApplicationContext web)
            throws Exception {
        long campaign = publish(2);
        admission.submit(campaign, user());
        jdbc.update("UPDATE claim_inbox_slots SET occupied=0 WHERE campaign_id=?", campaign);
        var mvc = MockMvcBuilders.webAppContextSetup(web).apply(springSecurity()).build();
        String path = "/api/admin/campaigns/" + campaign + "/stats/diagnostics";
        mvc.perform(get(path).with(SecurityMockMvcRequestPostProcessors.anonymous()))
                .andExpect(status().isUnauthorized());
        mvc.perform(
                        get(path)
                                .with(
                                        SecurityMockMvcRequestPostProcessors.user(
                                                new LoginPrincipal(
                                                        user(), "other", Role.USER, null))))
                .andExpect(status().isForbidden());
        long admin =
                jdbc.queryForObject("SELECT id FROM users WHERE username='admin-demo'", Long.class);
        mvc.perform(
                        get(path)
                                .with(
                                        SecurityMockMvcRequestPostProcessors.user(
                                                new LoginPrincipal(
                                                        admin, "admin-demo", Role.ADMIN, null))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.stats.campaignId").value(Long.toString(campaign)))
                .andExpect(jsonPath("$.data.consistent").value(false))
                .andExpect(jsonPath("$.data.findings[0].type").value("INBOX_SLOT"))
                .andExpect(jsonPath("$.data.findings[0].sampleId").value("1"));
        jdbc.update(
                "UPDATE claim_inbox_slots SET occupied=1 WHERE campaign_id=? AND slot_id=1",
                campaign);
        assertThat(processor.process(campaign, 1)).isOne();
    }

    private long publish(int stock) {
        return asAdmin(
                () -> {
                    var now = Instant.now();
                    var created =
                            campaigns.create(
                                    new DraftRequest(
                                            "持久领券",
                                            "",
                                            stock,
                                            now.minusSeconds(1),
                                            now.plusSeconds(60),
                                            now.plusSeconds(120),
                                            FulfillmentMode.LOCAL,
                                            null,
                                            null,
                                            null,
                                            testStoreId(),
                                            "饮品",
                                            "到店兑换",
                                            ClaimMode.QUEUED,
                                            2,
                                            ClaimDispatch.SQL_INBOX));
                    long id = Long.parseLong(created.id());
                    campaigns.publish(id);
                    return id;
                });
    }

    private <T> T asAdmin(Supplier<T> action) {
        long admin =
                jdbc.queryForObject("SELECT id FROM users WHERE username='admin-demo'", Long.class);
        var principal = new LoginPrincipal(admin, "admin-demo", Role.ADMIN, null);
        SecurityContextHolder.getContext()
                .setAuthentication(
                        UsernamePasswordAuthenticationToken.authenticated(
                                principal, null, List.of()));
        try {
            return action.get();
        } finally {
            SecurityContextHolder.clearContext();
        }
    }

    private long user() {
        return new SimpleJdbcInsert(jdbc)
                .withTableName("users")
                .usingColumns("username", "password_hash", "role")
                .usingGeneratedKeyColumns("id")
                .executeAndReturnKey(
                        Map.of(
                                "username",
                                UUID.randomUUID().toString(),
                                "password_hash",
                                "unused",
                                "role",
                                "USER"))
                .longValue();
    }

    private long count(String table, String filter, long campaign) {
        return jdbc.queryForObject(
                "SELECT COUNT(*) FROM " + table + " WHERE campaign_id=? AND " + filter,
                Long.class,
                campaign);
    }
}

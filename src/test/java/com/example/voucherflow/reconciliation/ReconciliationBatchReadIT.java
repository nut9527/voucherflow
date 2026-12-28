package com.example.voucherflow.reconciliation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.example.voucherflow.campaign.CampaignDtos.DraftRequest;
import com.example.voucherflow.campaign.CampaignService;
import com.example.voucherflow.campaign.model.ClaimMode;
import com.example.voucherflow.campaign.model.FulfillmentMode;
import com.example.voucherflow.fulfillment.ReceiptEvidence;
import com.example.voucherflow.fulfillment.SupplierEvidenceService;
import com.example.voucherflow.identity.LoginPrincipal;
import com.example.voucherflow.identity.model.Role;
import com.example.voucherflow.issuance.ClaimService;
import com.example.voucherflow.reconciliation.DifferenceClassifier.Observation;
import com.example.voucherflow.reconciliation.ReconciliationDtos.DiffDetail;
import com.example.voucherflow.reconciliation.ReconciliationStore.Lease;
import com.example.voucherflow.support.MySqlIntegrationTest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/** 真实订单与 MySQL 扫描，固定两次读取之间的变更时点。 */
@TestPropertySource(
        properties = {
            "voucherflow.reconciliation.interval-ms=3600000",
            "voucherflow.reconciliation.batch-size=200",
            "voucherflow.fulfillment.enabled=true",
            "voucherflow.fulfillment.api-token=local-reconciliation-test-password",
            "voucherflow.fulfillment.callback-secret=local-reconciliation-test-password",
            "voucherflow.fulfillment.worker-enabled=false"
        })
class ReconciliationBatchReadIT extends MySqlIntegrationTest {
    @Autowired CampaignService campaigns;
    @Autowired ClaimService claims;
    @Autowired ReconciliationWorker worker;
    @MockitoSpyBean ReconciliationStore store;
    @MockitoBean SupplierEvidenceService supplier;

    @Test
    void readsTwoFullPagesAndOneTailWithoutGoingPastFrozenUpperBound() {
        long campaign = publish(402, FulfillmentMode.LOCAL);
        var ids = new ArrayList<Long>();
        for (int i = 0; i < 401; i++) ids.add(issue(campaign));
        long run = store.create(campaign);
        assertThat(issue(campaign)).isGreaterThan(ids.getLast());
        clearInvocations(store);

        for (int scanned : List.of(200, 400, 401)) {
            worker.process(store.claim().orElseThrow());
            var detail = store.run(run);
            assertThat(detail.lastSeenId()).isEqualTo(ids.get(scanned - 1).toString());
            assertThat(detail.upperOrderId()).isEqualTo(ids.getLast().toString());
            assertThat(detail.scannedCount()).isEqualTo(scanned);
            assertThat(detail.state()).isEqualTo(scanned == 401 ? "COMPLETED" : "READY");
        }
        verify(store, times(3)).page(any(Lease.class));
        verify(store, times(3)).localOrders(anyList());
        verify(store, never()).order(anyLong());
        verifyNoInteractions(supplier);
        assertThat(store.diffs(run, 0, 1)).isEmpty();
    }

    @Test
    void rechecksChangedOrdersWhileKeepingStableNeighborsOutOfTheFindings() {
        long campaign = publish(4, FulfillmentMode.LOCAL);
        issue(campaign);
        long changed = issue(campaign);
        long inconsistent = issue(campaign);
        issue(campaign);
        var original = store.order(changed);
        int ledgerEntries = count("stock_ledger", campaign);
        long run = store.create(campaign);
        doAnswer(
                        call -> {
                            // 初读已经结束。分别注入正常的版本推进和遗漏版本递增的异常状态变化。
                            jdbc.update(
                                    "UPDATE fulfillment_orders SET revision=revision+1 WHERE id=?",
                                    changed);
                            jdbc.update(
                                    "UPDATE fulfillment_orders SET status='FAILED' WHERE id=?",
                                    inconsistent);
                            return call.callRealMethod();
                        })
                .when(store)
                .localOrders(anyList());
        worker.process(store.claim().orElseThrow());

        var diffs = store.diffs(run, 0, 5);
        assertThat(diffs)
                .extracting(DiffDetail::orderId)
                .containsExactlyInAnyOrder(Long.toString(changed), Long.toString(inconsistent));
        assertThat(diffs)
                .allSatisfy(
                        diff -> {
                            assertThat(diff.diffType()).isEqualTo("AWAITING_CONFIRMATION");
                            assertThat(diff.state()).isEqualTo("NEEDS_RECHECK");
                            assertThat(diff.observedRevision())
                                    .isEqualTo(
                                            store.order(Long.parseLong(diff.orderId())).revision());
                        });
        assertThat(store.order(changed).revision()).isEqualTo(original.revision() + 1);
        assertThat(store.run(run).scannedCount()).isEqualTo(4);
        assertThat(count("stock_ledger", campaign)).isEqualTo(ledgerEntries);
        assertThat(count("user_vouchers", campaign)).isEqualTo(4);
    }

    @Test
    void missingSecondReadDoesNotSkipOrdersOrCommitHalfAPage() {
        long campaign = publish(2, FulfillmentMode.LOCAL);
        issue(campaign);
        var last = store.order(issue(campaign));
        long run = store.create(campaign);
        var lease = store.claim().orElseThrow();
        // 模拟初读包含一笔随后消失的订单，无需破坏订单关联的外键。
        var missing =
                new Observation(
                        Long.MAX_VALUE,
                        campaign,
                        last.revision(),
                        last.status(),
                        last.mode(),
                        last.jobState(),
                        last.manualQueryGrantedTotal(),
                        last.expiresAt(),
                        last.completedAt());
        var page = store.page(lease);
        doAnswer(call -> List.of(page.getFirst(), missing))
                .doCallRealMethod()
                .when(store)
                .page(lease);
        assertThatThrownBy(() -> worker.process(lease)).isInstanceOf(IllegalStateException.class);
        assertThat(store.run(run).lastSeenId()).isEqualTo("0");
        assertThat(store.run(run).scannedCount()).isZero();
        assertThat(store.diffs(run, 0, 1)).isEmpty();

        jdbc.update(
                "UPDATE reconciliation_runs SET lease_until=UTC_TIMESTAMP(3)-INTERVAL 1 SECOND WHERE id=?",
                run);
        var successor = store.claim().orElseThrow();
        assertThat(successor.token()).isNotEqualTo(lease.token());
        worker.process(lease);
        assertThat(store.run(run).scannedCount()).isZero();
        worker.process(successor);
        assertThat(store.run(run).scannedCount()).isEqualTo(2);
        assertThat(store.run(run).state()).isEqualTo("COMPLETED");
        assertThat(store.diffs(run, 0, 1)).isEmpty();
    }

    @Test
    void eachSupplierLookupIsFollowedByAFreshReadAndChangedRevisionCannotAuthorizeRelease() {
        long campaign = publish(3, FulfillmentMode.SUPPLIER);
        var ids = List.of(issue(campaign), issue(campaign), issue(campaign));
        long changed = ids.get(1);
        var before = store.order(changed);
        when(supplier.observe(anyLong()))
                .thenAnswer(
                        call -> {
                            assertThat(
                                            TransactionSynchronizationManager
                                                    .isActualTransactionActive())
                                    .isFalse();
                            if ((long) call.getArgument(0) == changed) {
                                jdbc.update(
                                        "UPDATE fulfillment_orders SET revision=revision+1 WHERE id=?",
                                        changed);
                                return new ReceiptEvidence(0, "REJECTED", 2L, null);
                            }
                            return new ReceiptEvidence(0, "ACCEPTED", 1L, null);
                        });
        long run = store.create(campaign);
        clearInvocations(store, supplier);
        long start = System.nanoTime();
        worker.process(store.claim().orElseThrow());
        long micros = (System.nanoTime() - start) / 1000;
        verify(store).page(any(Lease.class));
        verify(store, never()).localOrders(anyList());
        verify(store, times(3)).order(anyLong());
        verify(supplier, times(3)).observe(anyLong());
        var sequence = inOrder(supplier, store);
        for (var id : ids) {
            sequence.verify(supplier).observe(id);
            sequence.verify(store).order(id);
        }
        var diffs = store.diffs(run, 0, 5);
        assertThat(diffs)
                .extracting(DiffDetail::state)
                .containsExactlyInAnyOrder("OBSERVING", "NEEDS_RECHECK", "OBSERVING");
        assertThat(diffs)
                .filteredOn(row -> row.orderId().equals(Long.toString(changed)))
                .singleElement()
                .satisfies(
                        row -> {
                            assertThat(row.state()).isEqualTo("NEEDS_RECHECK");
                            assertThat(row.observedRevision()).isEqualTo(before.revision() + 1);
                            assertThat(row.supplierVersion()).isEqualTo(2);
                        });
        assertThat(store.order(changed).status()).isEqualTo(before.status());
        assertThat(count("stock_ledger", campaign)).isEqualTo(3);
        assertThat(count("user_vouchers", campaign)).isZero();
        System.out.printf(
                "SUPPLIER_CHECK evidence=mock pages=1 observations=3 singleReads=3 rechecks=1 "
                        + "releases=0 issued=0 elapsedUs=%d%n",
                micros);
    }

    private int count(String table, long campaign) {
        return jdbc.queryForObject(
                "SELECT COUNT(*) FROM " + table + " WHERE campaign_id=?", Integer.class, campaign);
    }

    private long publish(int stock, FulfillmentMode mode) {
        return as(
                "admin-demo",
                Role.ADMIN,
                () -> {
                    var now = Instant.now();
                    boolean remote = mode == FulfillmentMode.SUPPLIER;
                    var draft =
                            campaigns.create(
                                    new DraftRequest(
                                            "复读校验",
                                            "",
                                            stock,
                                            now.minusSeconds(1),
                                            now.plusSeconds(600),
                                            now.plusSeconds(1200),
                                            mode,
                                            remote ? "simulator" : null,
                                            remote ? "coffee" : null,
                                            remote ? "v1" : null,
                                            testStoreId(),
                                            "饮品",
                                            "到店兑换",
                                            ClaimMode.DIRECT));
                    long id = Long.parseLong(draft.id());
                    campaigns.publish(id);
                    return id;
                });
    }

    private long issue(long campaign) {
        String name = UUID.randomUUID().toString();
        jdbc.update(
                "INSERT INTO users(username,password_hash,role) VALUES(?,'unused','USER')", name);
        return as(name, Role.USER, () -> Long.parseLong(claims.claim(campaign).orderId()));
    }

    private <T> T as(String name, Role role, Supplier<T> action) {
        var id = jdbc.queryForObject("SELECT id FROM users WHERE username=?", Long.class, name);
        var principal = new LoginPrincipal(id, name, role, null);
        SecurityContextHolder.getContext()
                .setAuthentication(
                        UsernamePasswordAuthenticationToken.authenticated(
                                principal, null, principal.getAuthorities()));
        try {
            return action.get();
        } finally {
            SecurityContextHolder.clearContext();
        }
    }
}

package com.example.voucherflow.queue;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.queue.ClaimDecisions.Result;
import com.example.voucherflow.redemption.VoucherDtos;
import com.example.voucherflow.redemption.VoucherOwnerKey;
import com.example.voucherflow.redemption.VoucherQueryService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ClaimResultWaitTest {
    private static final long USER = 8;
    private static final UUID ID = ClaimCommand.idFor(12, USER);
    private static final VoucherOwnerKey OWNER = new VoucherOwnerKey(91, USER);
    private static final Result FULFILLED =
            new Result(ID.toString(), "FULFILLED", "90", "91", null);
    private static final VoucherDtos.Detail DETAIL =
            new VoucherDtos.Detail(
                    "91",
                    "90",
                    "12",
                    "campaign",
                    "UNUSED",
                    null,
                    null,
                    null,
                    "3",
                    "shop",
                    "item",
                    "rules",
                    "code");

    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private final ClaimStatusCache cache = mock(ClaimStatusCache.class);
    private final VoucherQueryService vouchers = mock(VoucherQueryService.class);
    private final ClaimResultDetails details =
            new ClaimResultDetails(
                    new ClaimStatusCache(null, null, metrics, false, 1),
                    vouchers,
                    metrics,
                    32,
                    true);
    private final ClaimResultWait wait =
            new ClaimResultWait(
                    mock(ClaimDecisions.class),
                    cache,
                    new ClaimResultWaiters(1, metrics),
                    details,
                    metrics,
                    1,
                    8);

    @AfterEach
    void tearDown() {
        wait.shutdown();
        details.close();
        metrics.close();
    }

    @Test
    void oneReaderCanServeAnotherRequestWhileTheVoucherQueryIsRunning() throws Exception {
        when(cache.cachedTerminal(ID, USER)).thenReturn(Optional.of(FULFILLED));
        var started = new CountDownLatch(1);
        var status = new CompletableFuture<ClaimResultView>();
        var withVoucher = new CompletableFuture<ClaimResultView>();
        when(vouchers.ownedDetailsForUsers(List.of(OWNER)))
                .thenAnswer(
                        call -> {
                            started.countDown();
                            status.get(2, SECONDS);
                            return Map.of(OWNER, DETAIL);
                        });

        wait.request(ID, USER, true, withVoucher::complete, withVoucher::completeExceptionally)
                .start();
        assertThat(started.await(2, SECONDS)).isTrue();
        wait.request(ID, USER, false, status::complete, status::completeExceptionally).start();

        assertThat(status.get(2, SECONDS).voucher()).isNull();
        assertThat(withVoucher.get(2, SECONDS).voucher()).isEqualTo(DETAIL);
        assertThat(metrics.get("vf.claim.result.wait.callback.delay").timer().count()).isOne();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void disconnectOrTimeoutReleasesWaiterAndSuppressesLateCompletion(boolean timeout)
            throws Exception {
        when(cache.enabled()).thenReturn(true);
        when(cache.cachedTerminal(ID, USER)).thenReturn(Optional.empty(), Optional.of(FULFILLED));
        var started = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        var delivered = new AtomicInteger();
        var failed = new AtomicInteger();
        when(vouchers.ownedDetailsForUsers(List.of(OWNER)))
                .thenAnswer(
                        call -> {
                            started.countDown();
                            resume.await(2, SECONDS);
                            return Map.of(OWNER, DETAIL);
                        });
        var request =
                wait.request(
                        ID,
                        USER,
                        true,
                        result -> delivered.incrementAndGet(),
                        ex -> failed.incrementAndGet());
        request.start();
        try {
            assertThat(started.await(2, SECONDS)).isTrue();
            assertThat(metrics.get("vf.claim.result.wait.active").gauge().value()).isEqualTo(1);
            if (timeout) request.timedOut();
            request.close();
            request.timedOut();
        } finally {
            resume.countDown();
        }

        assertThat(details.readAsync(ID, USER, FULFILLED).get(2, SECONDS).voucher())
                .isEqualTo(DETAIL);
        assertThat(delivered).hasValue(timeout ? 1 : 0);
        assertThat(failed).hasValue(0);
        assertThat(metrics.get("vf.claim.result.wait.active").gauge().value()).isZero();
    }

    @Test
    void preservesTheDetailReadDeadlineAndReportsBusy() {
        when(cache.cachedTerminal(ID, USER)).thenReturn(Optional.of(FULFILLED));
        var resume = new CountDownLatch(1);
        when(vouchers.ownedDetailsForUsers(List.of(OWNER)))
                .thenAnswer(
                        call -> {
                            resume.await(3, SECONDS);
                            return Map.of(OWNER, DETAIL);
                        });
        var response = new CompletableFuture<ClaimResultView>();
        try {
            wait.request(ID, USER, true, response::complete, response::completeExceptionally)
                    .start();
            assertThatThrownBy(() -> response.get(2, SECONDS))
                    .cause()
                    .isInstanceOfSatisfying(
                            BusinessException.class,
                            ex -> assertThat(ex.code()).isEqualTo(ErrorCode.SYSTEM_BUSY));
            assertThat(metrics.get("vf.claim.result.wait.detail.timeout").counter().count())
                    .isOne();
        } finally {
            resume.countDown();
        }
    }

    @Test
    void ignoresOtherOwnersAndRejectsWrongOrderOrCampaign() {
        when(cache.cachedTerminal(ID, USER)).thenReturn(Optional.of(FULFILLED));
        when(vouchers.ownedDetailsForUsers(List.of(OWNER)))
                .thenReturn(
                        Map.of(new VoucherOwnerKey(91, USER + 1), DETAIL),
                        Map.of(
                                OWNER,
                                new VoucherDtos.Detail(
                                        "91",
                                        "92",
                                        "12",
                                        "campaign",
                                        "UNUSED",
                                        null,
                                        null,
                                        null,
                                        "3",
                                        "shop",
                                        "item",
                                        "rules",
                                        "code")),
                        Map.of(
                                OWNER,
                                new VoucherDtos.Detail(
                                        "91",
                                        "90",
                                        "13",
                                        "campaign",
                                        "UNUSED",
                                        null,
                                        null,
                                        null,
                                        "3",
                                        "shop",
                                        "item",
                                        "rules",
                                        "code")));
        for (int i = 0; i < 3; i++) {
            var response = new CompletableFuture<ClaimResultView>();
            wait.request(ID, USER, true, response::complete, response::completeExceptionally)
                    .start();
            assertThatThrownBy(() -> response.get(2, SECONDS))
                    .cause()
                    .isInstanceOfSatisfying(
                            BusinessException.class,
                            ex -> assertThat(ex.code()).isEqualTo(ErrorCode.NOT_FOUND));
        }
    }
}

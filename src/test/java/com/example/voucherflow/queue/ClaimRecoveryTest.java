package com.example.voucherflow.queue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.example.voucherflow.common.ApiResponse;
import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.identity.CurrentUser;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;

class ClaimRecoveryTest {
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private final ClaimDecisions decisions = mock(ClaimDecisions.class);
    private final ClaimResultDetails details = mock(ClaimResultDetails.class);
    private final CurrentUser user = mock(CurrentUser.class);

    @Test
    void concurrentRetriesCoalesceAndThePermitSurvivesTimeoutAndOverflow() throws Exception {
        var recovery = new ClaimRecovery(decisions, details, metrics, 1, 1);
        var id = ClaimCommand.idFor(12, 21);
        var first = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        when(decisions.find(id, 21))
                .thenAnswer(
                        call -> {
                            first.countDown();
                            assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
                            return Optional.of(ClaimResultWait.queued(id));
                        });
        try (var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            var owner = clients.submit(() -> recovery.find(id, 21, false));
            try {
                assertThat(first.await(2, TimeUnit.SECONDS)).isTrue();
                var other = ClaimCommand.idFor(12, 22);
                assertThatThrownBy(() -> recovery.find(other, 22, false))
                        .isInstanceOfSatisfying(
                                BusinessException.class,
                                ex -> assertThat(ex.code()).isEqualTo(ErrorCode.RESULT_UNKNOWN));
                assertThat(metrics.get("vf.claim.recovery.timeout").counter().count()).isOne();
                var retry = clients.submit(() -> recovery.find(id, 21, false));
                // A third caller must get an explicit unknown while the two admitted requests are
                // pending.
                org.awaitility.Awaitility.await()
                        .pollInterval(java.time.Duration.ofMillis(2))
                        .atMost(java.time.Duration.ofMillis(300))
                        .until(
                                () ->
                                        metrics.get("vf.claim.recovery.inflight").gauge().value()
                                                == 2);
                when(user.requireUserId()).thenReturn(23L);
                var controller =
                        new ClaimStatusController(
                                user, decisions, null, null, null, details, Optional.of(recovery));
                var busy = controller.byCampaign(12, true);
                assertThat(busy.getStatusCode().value()).isEqualTo(503);
                assertThat(((ApiResponse<?>) busy.getBody()).code()).isEqualTo("RESULT_UNKNOWN");
                assertThat(busy.getHeaders().getFirst("Retry-After")).isEqualTo("1");
                assertThat(metrics.get("vf.claim.recovery.overflow").counter().count()).isOne();
                release.countDown();
                assertThat(retry.get()).isEqualTo(owner.get());
            } finally {
                release.countDown();
            }
        }
        verify(decisions).find(id, 21);
        assertThat(metrics.get("vf.claim.recovery.active").gauge().value()).isZero();
    }

    @Test
    void unavailableDatabaseIsNotReportedAsMissingAndDoesNotLeakThePermit() {
        var recovery = new ClaimRecovery(decisions, details, metrics, 1, 0);
        var id = ClaimCommand.idFor(12, 21);
        when(decisions.find(id, 21))
                .thenThrow(new DataAccessResourceFailureException("test"))
                .thenReturn(Optional.empty());
        assertThatThrownBy(() -> recovery.find(id, 21, true))
                .isInstanceOfSatisfying(
                        BusinessException.class,
                        e -> assertThat(e.code()).isEqualTo(ErrorCode.RESULT_UNKNOWN));
        assertThat(recovery.find(id, 21, true)).isEmpty();
        assertThat(metrics.get("vf.claim.recovery.unavailable").counter().count()).isOne();
    }
}

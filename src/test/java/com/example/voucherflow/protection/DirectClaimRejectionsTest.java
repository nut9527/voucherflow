package com.example.voucherflow.protection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.example.voucherflow.campaign.CampaignReadService;
import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.campaign.model.ClaimMode;
import com.example.voucherflow.campaign.model.FulfillmentMode;
import com.example.voucherflow.identity.CurrentUser;
import com.example.voucherflow.issuance.ClaimController;
import com.example.voucherflow.issuance.ClaimService;
import com.example.voucherflow.queue.ClaimQueueGateway;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentMatchers;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

class DirectClaimRejectionsTest {
    @ParameterizedTest
    @CsvSource({"LOCAL,direct", "SUPPLIER,supplier"})
    void countsOnlyDirect429sByFulfillmentAndSource(FulfillmentMode mode, String flow) {
        var metrics = new SimpleMeterRegistry();
        var redis = mock(StringRedisTemplate.class);
        when(redis.execute(
                        ArgumentMatchers.<RedisScript<List>>any(), anyList(), any(Object[].class)))
                .thenReturn(List.of(1L, 1500L)) // 直领用户限流
                .thenReturn(List.of(2L, 1500L)) // 直领活动限流
                .thenReturn(List.of(0L, 0L)) // 直领准入通过，并发许可耗尽
                .thenThrow(new DataAccessResourceFailureException("offline"))
                .thenReturn(List.of(1L, 1500L)); // 排队领取被拒，不能算入直领
        var limits =
                new RateLimitProperties(
                        true, 2, 100, 10, Duration.ofSeconds(1), Duration.ofMinutes(1), 100, 100);
        var admission =
                new ClaimAdmissionService(
                        limits,
                        new RedisRateLimiter(redis, metrics),
                        metrics,
                        mock(SqlAdmissionBudget.class));
        var campaigns = mock(CampaignReadService.class);
        when(campaigns.claimRoute(1L))
                .thenReturn(
                        new CampaignReadService.ClaimRoute(
                                ClaimMode.DIRECT, ClaimDispatch.BROKER, mode));
        when(campaigns.claimRoute(2L))
                .thenReturn(
                        new CampaignReadService.ClaimRoute(
                                ClaimMode.QUEUED, ClaimDispatch.BROKER, mode));
        var user = mock(CurrentUser.class);
        when(user.requireUserId()).thenReturn(42L);
        var claims = mock(ClaimService.class);
        var capacity = new DirectClaimConcurrency(true, 1, 0, metrics);
        when(claims.claim(1L))
                .thenAnswer(call -> capacity.execute(() -> capacity.execute(() -> null)));
        var controller =
                new ClaimController(
                        claims,
                        admission,
                        campaigns,
                        user,
                        mock(ClaimQueueGateway.class),
                        null,
                        null);

        var counters = metrics.get("vf.claim.direct.rejected").counters();
        assertThat(counters).hasSize(6).allSatisfy(counter -> assertThat(counter.count()).isZero());
        for (String reason : List.of("claim_user", "claim_campaign", "concurrency")) {
            assertThatThrownBy(() -> controller.claim(1L))
                    .isInstanceOfSatisfying(
                            AdmissionException.class,
                            ex -> {
                                assertThat(ex.status()).isEqualTo(429);
                                assertThat(ex.response().code()).isEqualTo("RATE_LIMITED");
                                assertThat(ex.retryAfterSeconds())
                                        .isEqualTo(reason.equals("concurrency") ? 1L : 2L);
                            });
            assertThat(
                            metrics.get("vf.claim.direct.rejected")
                                    .tags("flow", flow, "reason", reason)
                                    .counter()
                                    .count())
                    .isEqualTo(1);
        }
        assertThatThrownBy(() -> controller.claim(1L))
                .isInstanceOfSatisfying(
                        AdmissionException.class, ex -> assertThat(ex.status()).isEqualTo(503));
        assertThatThrownBy(() -> controller.claim(2L))
                .isInstanceOfSatisfying(
                        AdmissionException.class, ex -> assertThat(ex.status()).isEqualTo(429));
        verify(claims).claim(1L);
        assertThat(counters.stream().mapToDouble(Counter::count).sum()).isEqualTo(3);
    }
}

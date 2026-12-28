package com.example.voucherflow.protection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.example.voucherflow.protection.SqlAdmissionProperties.Mode;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

class SqlAdmissionBudgetTest {
    private final StringRedisTemplate redis = mock(StringRedisTemplate.class);

    @Test
    void expectedQuotaDenialsPreserveTheHttpContractAndFailuresKeepTheirStack() {
        for (String scope : List.of("sql_global", "sql_campaign")) {
            var denied = AdmissionException.throttled(1200, scope);
            var response = denied.toResponse();
            assertThat(denied.getStackTrace()).isEmpty();
            assertThat(response.getStatusCode().value()).isEqualTo(429);
            assertThat(response.getHeaders().getFirst("Retry-After")).isEqualTo("2");
            assertThat(response.getBody().code()).isEqualTo("RATE_LIMITED");
            assertThat(response).isEqualTo(new AdmissionExceptionHandler().handle(denied));
        }
        assertThat(AdmissionException.unavailable().getStackTrace()).isNotEmpty();
        assertThat(AdmissionException.throttled(1000, "sql_unavailable").getStackTrace())
                .isNotEmpty();
    }

    @Test
    void oneScriptOnSinglePrimaryAndSeparateBudgetsWithoutDetailOrOnCluster() throws IOException {
        var factory = mock(LettuceConnectionFactory.class);
        when(redis.getConnectionFactory()).thenReturn(factory);
        var metrics = new SimpleMeterRegistry();
        var original =
                new RateLimitProperties(
                        true, 2, 5, 5, Duration.ofSeconds(1), Duration.ofMinutes(1), 99, 11);
        var budget = budget(Mode.ENFORCE, metrics);
        var service =
                new ClaimAdmissionService(
                        original, new RedisRateLimiter(redis, metrics), metrics, budget);
        var keys =
                List.of(
                        "vf:limit:claim:{5}:user:42",
                        "vf:limit:claim:{5}:bucket",
                        "detail",
                        SqlAdmissionBudget.RATE,
                        "vf:{sql-admission}:enforce:global",
                        "vf:{sql-admission}:enforce:active",
                        "vf:{sql-admission}:enforce:campaign:5");
        when(redis.execute(
                        ArgumentMatchers.<RedisScript<List>>any(), eq(keys), any(Object[].class)))
                .thenReturn(List.of(0L, 0L, "cached", "share"));
        assertThat(service.checkSql(42, 5, "detail")).isEqualTo("cached");
        verify(redis).getConnectionFactory();
        verify(redis)
                .execute(ArgumentMatchers.<RedisScript<List>>any(), eq(keys), any(Object[].class));
        verifyNoMoreInteractions(redis);

        when(redis.execute(
                        ArgumentMatchers.<RedisScript<List>>any(),
                        eq(keys.subList(0, 2)),
                        any(Object[].class)))
                .thenReturn(List.of(0L, 0L));
        when(redis.execute(
                        ArgumentMatchers.<RedisScript<String>>any(),
                        eq(keys.subList(3, 7)),
                        any(Object[].class)))
                .thenReturn("share");
        assertThat(service.checkSql(42, 5, null)).isNull();
        when(factory.isClusterAware()).thenReturn(true);
        var cluster =
                new ClaimAdmissionService(
                        original, new RedisRateLimiter(redis, metrics), metrics, budget);
        assertThat(cluster.checkSql(42, 5, "detail")).isNull();
        verify(redis, org.mockito.Mockito.times(2))
                .execute(
                        ArgumentMatchers.<RedisScript<List>>any(),
                        eq(keys.subList(0, 2)),
                        any(Object[].class));
        verify(redis, org.mockito.Mockito.times(2))
                .execute(
                        ArgumentMatchers.<RedisScript<String>>any(),
                        eq(keys.subList(3, 7)),
                        any(Object[].class));
    }

    @Test
    void disabledUserLimiterStillChecksSqlAndOffSqlOnlyRunsOriginalChecks() throws IOException {
        var metrics = new SimpleMeterRegistry();
        var limiter = new RedisRateLimiter(redis, metrics);
        var original =
                new RateLimitProperties(
                        false, 2, 5, 5, Duration.ofSeconds(1), Duration.ofMinutes(1), 99, 11);
        when(redis.execute(
                        ArgumentMatchers.<RedisScript<String>>any(),
                        eq(
                                List.of(
                                        SqlAdmissionBudget.RATE,
                                        "vf:{sql-admission}:enforce:global",
                                        "vf:{sql-admission}:enforce:active",
                                        "vf:{sql-admission}:enforce:campaign:2")),
                        any(Object[].class)))
                .thenReturn("global");
        var sqlOnly =
                new ClaimAdmissionService(
                        original, limiter, metrics, budget(Mode.ENFORCE, metrics));
        assertThatThrownBy(() -> sqlOnly.checkSql(1, 2, "detail"))
                .isInstanceOfSatisfying(
                        AdmissionException.class,
                        e -> assertThat(e.scope()).isEqualTo("sql_global"));
        var enabled =
                new RateLimitProperties(
                        true, 2, 5, 5, Duration.ofSeconds(1), Duration.ofMinutes(1), 99, 11);
        when(redis.execute(
                        ArgumentMatchers.<RedisScript<List>>any(), anyList(), any(Object[].class)))
                .thenReturn(List.of(0L, 0L));
        var originalOnly =
                new ClaimAdmissionService(enabled, limiter, metrics, budget(Mode.OFF, metrics));
        assertThat(originalOnly.checkSql(1, 2, "detail")).isNull();
        verify(redis)
                .execute(
                        ArgumentMatchers.<RedisScript<List>>any(),
                        eq(List.of("vf:limit:claim:{2}:user:1", "vf:limit:claim:{2}:bucket")),
                        any(Object[].class));
    }

    @Test
    void offDoesNotConsultRedis() throws IOException {
        budget(Mode.OFF, new SimpleMeterRegistry()).check(1);
        verifyNoInteractions(redis);
    }

    @Test
    void missingRedisOnlyRejectsEnforcedAdmissionsAndPreservesRetryContract() throws IOException {
        when(redis.execute(
                        ArgumentMatchers.<RedisScript<String>>any(),
                        anyList(),
                        any(Object[].class)))
                .thenThrow(new DataAccessResourceFailureException("offline"));
        var observed = new SimpleMeterRegistry();
        budget(Mode.OBSERVE, observed).check(11);
        assertThat(
                        observed.get("vf.claim.sql.admission")
                                .tags("outcome", "would_reject", "reason", "unavailable")
                                .counter()
                                .count())
                .isOne();
        var enforced = budget(Mode.ENFORCE, new SimpleMeterRegistry());
        assertThatThrownBy(() -> enforced.check(11))
                .isInstanceOfSatisfying(
                        AdmissionException.class,
                        ex -> {
                            assertThat(ex.status()).isEqualTo(429);
                            assertThat(ex.scope()).isEqualTo("sql_unavailable");
                            assertThat(ex.retryAfterSeconds()).isOne();
                        });
    }

    private SqlAdmissionBudget budget(Mode mode, SimpleMeterRegistry metrics) throws IOException {
        return new SqlAdmissionBudget(redis, new SqlAdmissionProperties(mode, 720, 144), metrics);
    }
}

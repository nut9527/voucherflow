package com.example.voucherflow.queue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.example.voucherflow.protection.SqlAdmissionBudget;
import com.example.voucherflow.protection.SqlAdmissionProperties;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

class SqlCapacityFeedbackTest {
    @TestConfiguration(proxyBeanMethods = false)
    @EnableConfigurationProperties(SqlAdmissionProperties.class)
    static class Settings {}

    private final StringRedisTemplate redis = mock(StringRedisTemplate.class);
    private final ApplicationContextRunner context =
            new ApplicationContextRunner()
                    .withBean(StringRedisTemplate.class, () -> redis)
                    .withPropertyValues("voucherflow.sql-admission.mode=observe")
                    .withBean(MeterRegistry.class, () -> new SimpleMeterRegistry())
                    .withUserConfiguration(Settings.class, SqlCapacityFeedback.class);

    @Test
    void defaultsToLegacyWithoutChangingTheExistingBudgetProperties() {
        verifyMode(context, "legacy");
    }

    @Test
    void deploymentEnvironmentSelectsBalancedPolicy() {
        var environment =
                new SystemEnvironmentPropertySource(
                        "systemEnvironment",
                        Map.of("VOUCHERFLOW_SQLADMISSION_FEEDBACKPOLICY", "balanced"));
        verifyMode(
                context.withInitializer(
                        ctx -> ctx.getEnvironment().getPropertySources().addFirst(environment)),
                "balanced");
    }

    @Test
    void unknownPolicyDoesNotSilentlySwitchControllers() {
        context.withPropertyValues("voucherflow.sql-admission.feedback-policy=invalid")
                .run(
                        ctx ->
                                assertThat(ctx.getStartupFailure())
                                        .hasRootCauseInstanceOf(IllegalArgumentException.class));
    }

    @Test
    void onlyNewIngressTimeoutsAreReportedOnEachSample() {
        when(redis.execute(
                        ArgumentMatchers.<RedisScript<List>>any(), anyList(), any(Object[].class)))
                .thenReturn(List.of(180L, 0L, -1L, -1L, 0L, 0L, 0L));
        context.withPropertyValues("voucherflow.sql-admission.feedback-policy=balanced")
                .run(
                        ctx -> {
                            var feedback = ctx.getBean(SqlCapacityFeedback.class);
                            var saturated =
                                    ctx.getBean(MeterRegistry.class)
                                            .counter("vf.claim.ingress.saturated");
                            saturated.increment(80);
                            feedback.sample();
                            saturated.increment(3);
                            feedback.sample();
                            for (String delta : List.of("80", "3")) {
                                verify(redis)
                                        .execute(
                                                ArgumentMatchers.<RedisScript<List>>any(),
                                                anyList(),
                                                eq("0"),
                                                eq("0"),
                                                eq("0"),
                                                eq("0"),
                                                eq("0"),
                                                eq("-1"),
                                                eq("-1"),
                                                eq("720"),
                                                eq("balanced"),
                                                eq(delta));
                            }
                        });
    }

    private void verifyMode(ApplicationContextRunner runner, String policy) {
        when(redis.execute(
                        ArgumentMatchers.<RedisScript<List>>any(), anyList(), any(Object[].class)))
                .thenReturn(List.of(180L, 0L, -1L, -1L, 0L, 0L, 0L));
        runner.run(
                ctx -> {
                    ctx.getBean(SqlCapacityFeedback.class).sample();
                    verify(redis)
                            .execute(
                                    ArgumentMatchers.<RedisScript<List>>any(),
                                    eq(
                                            List.of(
                                                    SqlCapacityFeedback.SAMPLES,
                                                    SqlAdmissionBudget.RATE,
                                                    SqlCapacityFeedback.HISTORY)),
                                    eq("0"),
                                    eq("0"),
                                    eq("0"),
                                    eq("0"),
                                    eq("0"),
                                    eq("-1"),
                                    eq("-1"),
                                    eq("720"),
                                    eq(policy),
                                    eq("0"));
                });
    }
}

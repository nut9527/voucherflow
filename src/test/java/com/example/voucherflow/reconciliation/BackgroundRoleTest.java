package com.example.voucherflow.reconciliation;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.voucherflow.fulfillment.FulfillmentProperties;
import com.example.voucherflow.infrastructure.BusinessMetrics;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.env.SystemEnvironmentPropertySource;

class BackgroundRoleTest {
    @TestConfiguration(proxyBeanMethods = false)
    @EnableConfigurationProperties(FulfillmentProperties.class)
    static class Binding {}

    @Test
    void deploymentFlagsRemoveScheduledScansAndBindPerInstanceBudgets() {
        var environment =
                new SystemEnvironmentPropertySource(
                        "systemEnvironment",
                        Map.of(
                                "VOUCHERFLOW_RECONCILIATION_WORKERENABLED", "false",
                                "VOUCHERFLOW_METRICS_ENABLED", "false",
                                "VOUCHERFLOW_FULFILLMENT_CONCURRENCY", "6",
                                "VOUCHERFLOW_FULFILLMENT_RETRYCONCURRENCY", "2"));
        new ApplicationContextRunner()
                .withInitializer(
                        ctx -> ctx.getEnvironment().getPropertySources().addFirst(environment))
                .withUserConfiguration(
                        Binding.class, BusinessMetrics.class, ReconciliationWorker.class)
                .run(
                        ctx -> {
                            assertThat(ctx).doesNotHaveBean(BusinessMetrics.class);
                            assertThat(ctx).doesNotHaveBean(ReconciliationWorker.class);
                            var budgets = ctx.getBean(FulfillmentProperties.class);
                            assertThat(budgets.getConcurrency()).isEqualTo(6);
                            assertThat(budgets.getRetryConcurrency()).isEqualTo(2);
                        });
    }
}

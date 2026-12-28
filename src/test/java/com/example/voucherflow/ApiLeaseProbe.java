package com.example.voucherflow;

import com.example.voucherflow.infrastructure.RedemptionPool;
import com.example.voucherflow.infrastructure.RedemptionPoolConfiguration;
import jakarta.servlet.Filter;
import jakarta.servlet.http.HttpServletRequest;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.jdbc.autoconfigure.JdbcConnectionDetails;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.core.Ordered;
import vfload.LeaseTiming;

@TestConfiguration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "vf.load.connectionAttribution", havingValue = "true")
class ApiLeaseProbe {
    static final class Window implements AutoCloseable {
        final ConcurrentLinkedQueue<LeaseTiming.Sample> samples = new ConcurrentLinkedQueue<>();
        final Map<String, String> campaigns;
        final Pool pool;

        Window(Pool pool, long hot, long direct, long supplier) {
            this.pool = pool;
            var routes = new java.util.HashMap<String, String>();
            routes.put("/api/campaigns/" + hot + "/claim", "queuedAdmission");
            if (direct > 0) routes.put("/api/campaigns/" + direct + "/claim", "directClaim");
            if (supplier > 0) routes.put("/api/campaigns/" + supplier + "/claim", "supplierClaim");
            campaigns = Map.copyOf(routes);
            pool.window = this;
        }

        @Override
        public void close() {
            pool.window = null;
        }

        String classify(HttpServletRequest request) {
            String path = request.getRequestURI();
            if ("GET".equals(request.getMethod())) {
                if (path.startsWith("/api/me/vouchers/")) return "voucherRead";
                if (path.startsWith("/api/me/claims/")) return "claimStatus";
            } else if ("POST".equals(request.getMethod())) {
                if (path.equals("/api/clerk/redemptions")) return "redeem";
                return campaigns.getOrDefault(path, "apiOther");
            }
            return "apiOther";
        }
    }

    static class Pool extends RedemptionPool {
        Pool(int reserved) {
            super(reserved);
        }

        final ThreadLocal<String> flow = new ThreadLocal<>();
        volatile Window window;

        @Override
        public Connection getConnection() throws SQLException {
            var active = window;
            if (active == null) return super.getConnection();
            var label = flow.get();
            return LeaseTiming.borrow(
                    super::getConnection, label == null ? "apiOther" : label, active.samples::add);
        }
    }

    @Bean
    RedemptionPoolConfiguration.Factory probeFactory() {
        return Pool::new;
    }

    @Bean
    @ConditionalOnProperty(
            name = "voucherflow.write-isolation.enabled",
            havingValue = "false",
            matchIfMissing = true)
    @ConfigurationProperties("spring.datasource.hikari")
    Pool attributedDataSource(JdbcConnectionDetails details) {
        var pool = new Pool(0);
        pool.setJdbcUrl(details.getJdbcUrl());
        pool.setUsername(details.getUsername());
        pool.setPassword(details.getPassword());
        return pool;
    }

    @Bean
    FilterRegistrationBean<Filter> leaseFlowFilter(javax.sql.DataSource source)
            throws SQLException {
        var pool = source.unwrap(Pool.class);
        Filter filter =
                (request, response, chain) -> {
                    var window = pool.window;
                    if (window != null)
                        pool.flow.set(window.classify((HttpServletRequest) request));
                    try {
                        chain.doFilter(request, response);
                    } finally {
                        pool.flow.remove();
                    }
                };
        var registration = new FilterRegistrationBean<>(filter);
        registration.setOrder(Ordered.HIGHEST_PRECEDENCE);
        return registration;
    }
}

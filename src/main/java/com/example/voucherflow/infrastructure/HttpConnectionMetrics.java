package com.example.voucherflow.infrastructure;

import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.metrics.IMetricsTracker;
import com.zaxxer.hikari.metrics.micrometer.MicrometerMetricsTrackerFactory;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import javax.sql.DataSource;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

/** Use the same Hikari acquisition callback for Micrometer and per-request timings. */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
final class HttpConnectionMetrics implements MeterBinder {
    private final ObjectProvider<DataSource> sources;

    HttpConnectionMetrics(ObjectProvider<DataSource> sources) {
        this.sources = sources;
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        sources.forEach(
                source -> {
                    if (source instanceof HikariDataSource pool) bind(pool, registry);
                    if (source instanceof RedemptionPool store) store.observeRedemptions(registry);
                });
    }

    static void bind(HikariDataSource pool, MeterRegistry registry) {
        if (pool.getMetricRegistry() != null || pool.getMetricsTrackerFactory() != null) return;
        var factory = new MicrometerMetricsTrackerFactory(registry);
        pool.setMetricsTrackerFactory((name, stats) -> new Tracker(factory.create(name, stats)));
    }

    private record Tracker(IMetricsTracker delegate) implements IMetricsTracker {
        @Override
        public void recordConnectionAcquiredNanos(long nanos) {
            var trace = HttpObservation.current();
            if (trace != null) trace.borrowed(nanos);
            delegate.recordConnectionAcquiredNanos(nanos);
        }

        @Override
        public void recordConnectionCreatedMillis(long millis) {
            delegate.recordConnectionCreatedMillis(millis);
        }

        @Override
        public void recordConnectionUsageMillis(long millis) {
            delegate.recordConnectionUsageMillis(millis);
        }

        @Override
        public void recordConnectionTimeout() {
            delegate.recordConnectionTimeout();
        }

        @Override
        public void close() {
            delegate.close();
        }
    }
}

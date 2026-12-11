package vfload;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.jdbc.autoconfigure.DataSourceProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.transaction.TransactionExecution;
import org.springframework.transaction.TransactionExecutionListener;

import com.zaxxer.hikari.HikariDataSource;

/**
 * Loaded only by the benchmark's external worker JVM. The production JAR stays
 * untouched.
 */
@Configuration(proxyBeanMethods = false)
public class WorkerTimingProbe {
    @Bean
    @ConfigurationProperties("spring.datasource.hikari")
    TimedPool dataSource(DataSourceProperties properties) {
        return properties.initializeDataSourceBuilder().type(TimedPool.class).build();
    }

    static class Timing {
        final long start = System.nanoTime();
        long checkoutNanos;
        long bodyStart;
        long commitStart;
        int active;
        int pending;
    }

    public static class TimedPool extends HikariDataSource implements TransactionExecutionListener {
        private final ThreadLocal<Timing> current = new ThreadLocal<>();
        private final AtomicLong transactionId = new AtomicLong();
        private final boolean attribution = Boolean.getBoolean("vf.load.connectionAttribution");

        @Override
        public void beforeBegin(TransactionExecution tx) {
            if (isClaimWorker()) {
                MDC.remove("vfWorkerTiming");
                current.set(new Timing());
            }
        }

        @Override
        public Connection getConnection() throws SQLException {
            var timing = current.get();
            if (timing == null)
                return checkout();
            var pool = getHikariPoolMXBean();
            if (pool != null) {
                timing.active = pool.getActiveConnections();
                timing.pending = pool.getThreadsAwaitingConnection();
            }
            long start = System.nanoTime();
            try {
                return checkout();
            } finally {
                timing.checkoutNanos += System.nanoTime() - start;
            }
        }

        private Connection checkout() throws SQLException {
            if (!attribution)
                return super.getConnection();
            String flow = isClaimWorker() ? "queuedWorker" : "workerOther";
            return LeaseTiming.borrow(super::getConnection, flow,
                    sample -> LoggerFactory.getLogger("vf.load.claimCommit").debug("VF_LEASE {} {} {} {}",
                            sample.flow(), sample.acquiredEpochMs(), sample.waitNanos(), sample.heldNanos()));
        }

        private static boolean isClaimWorker() {
            String name = Thread.currentThread().getName();
            return name.startsWith("claim-consume-") || name.startsWith("claim-bucket-");
        }

        @Override
        public void afterBegin(TransactionExecution tx, Throwable error) {
            var timing = current.get();
            if (error != null)
                current.remove();
            else if (timing != null)
                timing.bodyStart = System.nanoTime();
        }

        @Override
        public void beforeCommit(TransactionExecution tx) {
            var timing = current.get();
            if (timing != null)
                timing.commitStart = System.nanoTime();
        }

        @Override
        public void afterCommit(TransactionExecution tx, Throwable error) {
            long end = System.nanoTime();
            var timing = current.get();
            current.remove();
            if (timing == null || error != null)
                return;
            // Reuse the application's post-commit log. All durations are monotonic
            // microseconds.
            var unit = TimeUnit.NANOSECONDS;
            MDC.put("vfWorkerTiming", "VF_TX_US " + unit.toMicros(timing.checkoutNanos) + " "
                    + unit.toMicros(timing.commitStart - timing.bodyStart) + " "
                    + unit.toMicros(end - timing.commitStart) + " " + unit.toMicros(end - timing.start)
                    + " " + timing.active + " " + timing.pending + " TX_ID " + transactionId.incrementAndGet());
        }

        @Override
        public void afterRollback(TransactionExecution tx, Throwable error) {
            current.remove();
        }
    }
}

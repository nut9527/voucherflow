package vfload;

import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.ibatis.executor.Executor;
import org.apache.ibatis.mapping.MappedStatement;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Signature;
import org.apache.ibatis.session.ResultHandler;
import org.apache.ibatis.session.RowBounds;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.jdbc.autoconfigure.DataSourceProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.transaction.TransactionExecution;
import org.springframework.transaction.TransactionExecutionListener;

/** Loaded only by the benchmark's external worker JVM. The production JAR stays untouched. */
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
        long beforeCommitUs;
        long takenUs;
        long releasedUs;
        long releaseNanos;
        int active;
        int pending;
    }

    @Bean
    @ConditionalOnProperty(name = "voucherflow.load.issue-stages", havingValue = "true")
    InboxStages inboxStages(TimedPool pool) {
        return new InboxStages(pool);
    }

    // Attach mapper returns to the same transaction marker as the commit bounds.
    @Intercepts({
        @Signature(
                type = Executor.class,
                method = "query",
                args = {MappedStatement.class, Object.class, RowBounds.class, ResultHandler.class}),
        @Signature(
                type = Executor.class,
                method = "update",
                args = {MappedStatement.class, Object.class})
    })
    public record InboxStages(TimedPool pool) implements Interceptor {
        @Override
        public Object intercept(Invocation call) throws Throwable {
            var timing = pool.current.get();
            if (timing == null) return call.proceed();
            String id = ((MappedStatement) call.getArgs()[0]).getId();
            if (id.endsWith(".ClaimInboxWorkerMapper.lockDue")
                    || id.endsWith(".ClaimInboxWorkerMapper.lockDueBatch")) {
                var rows = call.proceed();
                timing.takenUs = TimedPool.epochMicros();
                return rows;
            }
            if (id.endsWith(".ClaimInboxWorkerMapper.finishAndRelease")) {
                long start = System.nanoTime();
                var count = call.proceed();
                timing.releaseNanos = System.nanoTime() - start;
                timing.releasedUs = TimedPool.epochMicros();
                return count;
            }
            return call.proceed();
        }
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
            if (timing == null) return checkout();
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
            if (!attribution) return super.getConnection();
            String flow = isClaimWorker() ? "queuedWorker" : "workerOther";
            return LeaseTiming.borrow(
                    super::getConnection,
                    flow,
                    sample ->
                            LoggerFactory.getLogger("vf.load.claimCommit")
                                    .debug(
                                            "VF_LEASE {} {} {} {}",
                                            sample.flow(),
                                            sample.acquiredEpochMs(),
                                            sample.waitNanos(),
                                            sample.heldNanos()));
        }

        private static boolean isClaimWorker() {
            String name = Thread.currentThread().getName();
            return name.startsWith("claim-consume-")
                    || name.startsWith("claim-bucket-")
                    || name.startsWith("claim-inbox-worker-");
        }

        private static long epochMicros() {
            var now = Instant.now();
            return now.getEpochSecond() * 1_000_000L + now.getNano() / 1_000;
        }

        @Override
        public void afterBegin(TransactionExecution tx, Throwable error) {
            var timing = current.get();
            if (error != null) current.remove();
            else if (timing != null) timing.bodyStart = System.nanoTime();
        }

        @Override
        public void beforeCommit(TransactionExecution tx) {
            var timing = current.get();
            if (timing != null) {
                timing.commitStart = System.nanoTime();
                if (Thread.currentThread().getName().startsWith("claim-inbox-worker-"))
                    timing.beforeCommitUs = epochMicros();
            }
        }

        @Override
        public void afterCommit(TransactionExecution tx, Throwable error) {
            long end = System.nanoTime();
            var timing = current.get();
            current.remove();
            if (timing == null || error != null) return;
            String window =
                    timing.beforeCommitUs == 0
                            ? ""
                            : " VF_COMMIT_US " + timing.beforeCommitUs + " " + epochMicros();
            if (timing.takenUs != 0 && timing.releasedUs != 0)
                window +=
                        " VF_INBOX_US "
                                + timing.takenUs
                                + " "
                                + timing.releasedUs
                                + " "
                                + TimeUnit.NANOSECONDS.toMicros(timing.releaseNanos);
            // Reuse the application's post-commit log. All durations are monotonic
            // microseconds.
            var unit = TimeUnit.NANOSECONDS;
            MDC.put(
                    "vfWorkerTiming",
                    "VF_TX_US "
                            + unit.toMicros(timing.checkoutNanos)
                            + " "
                            + unit.toMicros(timing.commitStart - timing.bodyStart)
                            + " "
                            + unit.toMicros(end - timing.commitStart)
                            + " "
                            + unit.toMicros(end - timing.start)
                            + " "
                            + timing.active
                            + " "
                            + timing.pending
                            + " TX_ID "
                            + transactionId.incrementAndGet()
                            + window);
        }

        @Override
        public void afterRollback(TransactionExecution tx, Throwable error) {
            current.remove();
        }
    }
}

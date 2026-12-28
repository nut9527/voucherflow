package com.example.voucherflow.queue;

import com.example.voucherflow.queue.mapper.ClaimInboxAdmissionMapper.Existing;
import io.micrometer.core.instrument.MeterRegistry;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.LongAdder;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/** 仅供隔离负载对照。对照组不写 V21，所有请求仍走原有 Redis、RocketMQ 与决定事务。 */
public final class MeasuredBrokerAdmissions extends BrokerClaimAdmissions {
    private static final class Probe extends DelegatingDataSource {
        final LongAdder count = new LongAdder();
        final LongAdder nanos = new LongAdder();

        Probe(JdbcTemplate jdbc) {
            super(jdbc.getDataSource());
        }

        @Override
        public Connection getConnection() throws SQLException {
            var start = System.nanoTime();
            Connection connection = super.getConnection();
            count.increment();
            nanos.add(System.nanoTime() - start);
            return connection;
        }
    }

    private final Probe probe;
    private final LongAdder attempts = new LongAdder();
    private final LongAdder boundAtSend = new LongAdder();
    private final LongAdder confirmations = new LongAdder();
    private final LongAdder lookups = new LongAdder();
    private final LongAdder batches = new LongAdder();
    private final LongAdder nanos = new LongAdder();
    private volatile boolean enabled = true;

    public MeasuredBrokerAdmissions(
            JdbcTemplate jdbc, ClaimQueueProperties config, MeterRegistry metrics) {
        this(new Probe(jdbc), config, metrics);
    }

    private MeasuredBrokerAdmissions(
            Probe probe, ClaimQueueProperties config, MeterRegistry metrics) {
        super(new JdbcTemplate(probe), config, metrics);
        this.probe = probe;
    }

    public void reset(boolean enabled) {
        this.enabled = enabled;
        attempts.reset();
        boundAtSend.reset();
        confirmations.reset();
        lookups.reset();
        batches.reset();
        nanos.reset();
        probe.count.reset();
        probe.nanos.reset();
    }

    @Override
    Action begin(ClaimCommand command, UUID token) {
        if (!enabled) return Action.SEND;
        attempts.increment();
        long start = System.nanoTime();
        try {
            var action = super.begin(command, token);
            if (action == Action.SEND && TransactionSynchronizationManager.hasResource(probe))
                boundAtSend.increment();
            return action;
        } finally {
            nanos.add(System.nanoTime() - start);
        }
    }

    @Override
    void confirm(UUID id) {
        if (!enabled) return;
        confirmations.increment();
        long start = System.nanoTime();
        try {
            super.confirm(id);
        } finally {
            nanos.add(System.nanoTime() - start);
        }
    }

    @Override
    boolean previouslyConfirmed(long campaign, long user, UUID id) {
        return enabled && super.previouslyConfirmed(campaign, user, id);
    }

    @Override
    List<Existing> confirmedForCampaign(long campaign, List<Long> users) {
        batches.increment();
        lookups.add(users.size());
        return super.confirmedForCampaign(campaign, users);
    }

    @Override
    void release(UUID id, UUID token) {
        if (enabled) super.release(id, token);
    }

    public Map<String, Long> snapshot() {
        return Map.of(
                "begin",
                attempts.sum(),
                "confirm",
                confirmations.sum(),
                "confirmedLookups",
                lookups.sum(),
                "lookupBatches",
                batches.sum(),
                "totalWriteUs",
                nanos.sum() / 1000,
                "acquisitions",
                probe.count.sum(),
                "acquireUs",
                probe.nanos.sum() / 1000,
                "boundAtSend",
                boundAtSend.sum());
    }
}

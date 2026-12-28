package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.voucherflow.InnodbDeadlockEvidence.Report;
import java.util.ArrayList;
import java.util.List;
import org.springframework.jdbc.core.JdbcTemplate;
import tools.jackson.databind.ObjectMapper;

/**
 * Only used on the disposable test server. Never save an InnoDB status string or exception message.
 */
public final class InboxDeadlockMonitor {
    static final String COUNT =
            "SELECT `COUNT` FROM information_schema.innodb_metrics WHERE NAME='lock_deadlocks'";
    static final String STATUS = "SHOW ENGINE INNODB STATUS";

    record Capture(
            long previousPollNanos, long observedNanos, long counterIncrease, Report cycle) {}

    record Evidence(
            int polls,
            int failures,
            int resets,
            long countIncrease,
            int statusReads,
            int completeCycles,
            long unseen,
            double pollingMs,
            double statusMs,
            List<Capture> captures) {}

    private final JdbcTemplate jdbc;
    private final List<Capture> captures = new ArrayList<>();
    private Long previous;
    private long previousPoll, increases, pollingNs, statusNs;
    private int polls, failures, resets, reads;

    public InboxDeadlockMonitor(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
        sample(); // Exclude earlier test cases and warmup.
    }

    void sample() {
        polls++;
        long start = System.nanoTime();
        Long count;
        try {
            count = jdbc.queryForObject(COUNT, Long.class);
        } catch (RuntimeException unavailable) {
            failures++;
            return;
        } finally {
            pollingNs += System.nanoTime() - start;
        }
        if (count == null) {
            failures++;
            return;
        }
        if (previous != null) {
            long delta = count - previous;
            if (delta < 0) resets++;
            if (delta > 0) {
                increases += delta;
                capture(delta);
            }
        }
        previousPoll = start;
        previous = count;
    }

    private void capture(long delta) {
        long start = System.nanoTime();
        reads++;
        try {
            // The engine only exposes the most recent cycle, even if several occurred between
            // polls.
            Report cycle =
                    jdbc.query(
                            STATUS,
                            rs -> {
                                if (!rs.next()) return null;
                                return InnodbDeadlockEvidence.parse(rs.getString(3));
                            });
            if (cycle != null && (captures.isEmpty() || !cycle.equals(captures.getLast().cycle)))
                captures.add(new Capture(previousPoll, System.nanoTime(), delta, cycle));
        } catch (RuntimeException unavailable) {
            failures++;
        } finally {
            statusNs += System.nanoTime() - start;
        }
    }

    Evidence finish() {
        sample();
        int complete = (int) captures.stream().filter(c -> c.cycle.complete()).count();
        return new Evidence(
                polls,
                failures,
                resets,
                increases,
                reads,
                complete,
                increases - captures.size(),
                pollingNs / 1e6,
                statusNs / 1e6,
                List.copyOf(captures));
    }

    public void assertControlledCycle() {
        var evidence = finish();
        assertThat(evidence.failures()).isZero();
        assertThat(evidence.countIncrease()).isOne();
        assertThat(evidence.captures()).hasSize(1);
        var cycle = evidence.captures().getFirst().cycle();
        System.out.println("VF_TEST_DEADLOCK " + new ObjectMapper().writeValueAsString(cycle));
        assertThat(cycle.complete()).as("Controlled two-writer deadlock").isTrue();
        assertThat(cycle.participants())
                .hasSize(2)
                .allSatisfy(
                        p -> {
                            assertThat(p.currentStatement()).isEqualTo("INSERT");
                            assertThat(p.waiting())
                                    .anyMatch(
                                            lock ->
                                                    "uk_claim_inbox_active_slot"
                                                            .equals(lock.index()));
                        });
    }
}

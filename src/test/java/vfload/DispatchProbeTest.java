package vfload;

import static org.assertj.core.api.Assertions.assertThat;
import static vfload.DispatchProbe.PERIOD;

import java.util.ArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class DispatchProbeTest {
    @Test
    void dropsElapsedSlotsAndLimitsOutstandingTasksToOne() {
        var tasks = new ArrayList<Runnable>();
        var lines = new ArrayList<String>();
        try (var probe = new DispatchProbe(tasks::add, lines::add)) {
            long first = System.nanoTime();
            long due = first - 2 * PERIOD - 5;
            assertThat(probe.tick(due, first)).isEqualTo(due + 3 * PERIOD);
            assertThat(lines).isEmpty();
            long second = System.nanoTime();
            probe.tick(second - PERIOD, second);
            assertThat(tasks).hasSize(1);
            assertThat(lines).hasSize(1);
            assertThat(lines.getFirst())
                    .matches("VF_DISPATCH [0-9]+ " + second + " " + PERIOD + " 0 -1 [0-9]+ 2");

            tasks.getFirst().run();
            long third = System.nanoTime();
            probe.tick(third, third);
            assertThat(tasks).hasSize(2);
            assertThat(lines).hasSize(2);
            String[] observed = lines.getLast().split(" ");
            assertThat(observed).hasSize(8);
            assertThat(Long.parseLong(observed[2])).isEqualTo(first);
            assertThat(Long.parseLong(observed[3])).isEqualTo(first - due);
            long submitted = Long.parseLong(observed[4]);
            assertThat(submitted).isBetween(first, second);
            assertThat(Long.parseLong(observed[5]))
                    .isBetween(second - submitted, third - submitted);
            assertThat(Long.parseLong(observed[6])).isBetween(submitted - first, second - first);
            assertThat(observed[7]).isEqualTo("2");
        }
    }

    @Test
    void reportsRejectionWithoutLeakingExceptionAndAllowsTheNextAttempt() {
        var lines = new ArrayList<String>();
        try (var probe =
                new DispatchProbe(
                        task -> {
                            if (lines.isEmpty()) throw new RejectedExecutionException("private");
                            task.run();
                        },
                        lines::add)) {
            for (int i = 0; i < 3; i++) {
                long wake = System.nanoTime();
                probe.tick(wake, wake);
            }
            assertThat(lines).hasSize(2);
            assertThat(lines.getFirst()).matches("VF_DISPATCH [0-9]+ -?[0-9]+ 0 0 -1 [0-9]+ 1");
            assertThat(lines.getLast())
                    .matches("VF_DISPATCH [0-9]+ -?[0-9]+ 0 -?[0-9]+ [0-9]+ [0-9]+ 0");
        }
    }

    @Test
    void runsOnDedicatedPlatformThreadAndReportsPendingSampleOnShutdown() throws Exception {
        var timer = new AtomicReference<Thread>();
        var submitted = new CountDownLatch(1);
        var lines = new ArrayList<String>();
        try (var probe =
                new DispatchProbe(
                        task -> {
                            timer.set(Thread.currentThread());
                            submitted.countDown();
                        },
                        lines::add)) {
            probe.start();
            probe.start();
            assertThat(submitted.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(timer.get().isVirtual()).isFalse();
            assertThat(timer.get()).isNotSameAs(Thread.currentThread());
        }
        assertThat(timer.get().isAlive()).isFalse();
        assertThat(lines).isNotEmpty();
        assertThat(lines.getLast())
                .matches("VF_DISPATCH [0-9]+ -?[0-9]+ [0-9]+ 0 -1 [0-9]+ [1-9][0-9]*");
    }
}

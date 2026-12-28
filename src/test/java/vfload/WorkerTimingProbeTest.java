package vfload;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import org.apache.ibatis.mapping.MappedStatement;
import org.apache.ibatis.plugin.Invocation;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

class WorkerTimingProbeTest {
    @Test
    void recordsPickupAndReleaseOnlyOnTheirOwnCommittedTransaction() throws Throwable {
        var thread = Thread.currentThread();
        String original = thread.getName();
        try (var pool = new WorkerTimingProbe.TimedPool()) {
            var probe = new WorkerTimingProbe.InboxStages(pool);
            thread.setName("claim-inbox-worker-0");
            pool.beforeBegin(null);
            pool.afterBegin(null, null);
            var batch = List.of(1, 2);
            assertThat(probe.intercept(statement("lockDue", batch))).isSameAs(batch);
            assertThat(probe.intercept(statement("finishAndRelease", 4))).isEqualTo(4);
            pool.beforeCommit(null);
            pool.afterCommit(null, null);
            assertThat(MDC.get("vfWorkerTiming"))
                    .containsPattern("VF_COMMIT_US \\d+ \\d+ VF_INBOX_US \\d+ \\d+ \\d+$");

            pool.beforeBegin(null);
            pool.afterBegin(null, null);
            probe.intercept(statement("lockDue", List.of()));
            pool.beforeCommit(null);
            pool.afterCommit(null, null);
            assertThat(MDC.get("vfWorkerTiming")).doesNotContain("VF_INBOX_US");
        } finally {
            MDC.remove("vfWorkerTiming");
            thread.setName(original);
        }
    }

    private static Invocation statement(String method, Object result) throws Throwable {
        var statement = mock(MappedStatement.class);
        when(statement.getId()).thenReturn("queue.ClaimInboxWorkerMapper." + method);
        var invocation = mock(Invocation.class);
        when(invocation.getArgs()).thenReturn(new Object[] {statement});
        when(invocation.proceed()).thenReturn(result);
        return invocation;
    }
}

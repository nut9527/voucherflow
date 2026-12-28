package vfload;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.longThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import com.example.voucherflow.queue.ClaimIngressTiming;
import io.lettuce.core.event.command.CommandStartedEvent;
import io.lettuce.core.protocol.AsyncCommand;
import io.lettuce.core.protocol.Command;
import io.lettuce.core.protocol.CommandType;
import io.lettuce.core.protocol.CommandWrapper;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.session.MapSession;
import org.springframework.session.SessionRepository;

class SessionCommandProbeTest {
    @AfterEach
    void clearRequest() {
        if (SessionCommandProbe.current() != null) SessionCommandProbe.current().finish();
    }

    @Test
    void rejectsUnknownSequencesAndNeverLogsIdentifiersOrFailureText() {
        for (var value :
                List.of(
                        "",
                        "0",
                        "-1",
                        "42 ",
                        "043",
                        "1234567890",
                        "42\n",
                        "private",
                        "steady ",
                        "STEADY")) assertThat(SessionCommandProbe.enter(value)).isNull();
        assertThat(SessionCommandProbe.enter("43").finish())
                .isEqualTo("VF_SESSION_READ 43 0 0 NONE -");
        assertThat(SessionCommandProbe.current()).isNull();

        SessionRepository<MapSession> sessions = mock();
        var failure = new QueryTimeoutException("private error");
        when(sessions.findById("private")).thenThrow(failure).thenReturn(new MapSession());
        var proxy =
                (SessionRepository<?>)
                        InboxTimingProbe.inboxSessionTiming()
                                .postProcessAfterInitialization(sessions, "sessionRepository");
        var request = SessionCommandProbe.enter("44");
        assertThatThrownBy(() -> proxy.findById("private")).isSameAs(failure);
        assertThat(proxy.findById("private")).isNotNull();
        assertThat(request.finish()).matches("VF_SESSION_READ 44 2 [0-9]+ TIMEOUT -");
    }

    @Test
    void pairsWrappedCommandsWithTheirOwnCompletionsAcrossThreads() throws InterruptedException {
        var request = SessionCommandProbe.enter("45");
        var earlier = started(request, "READ", CommandType.HGETALL);
        request.end(System.nanoTime(), true);
        var current = started(request, "EXISTS", CommandType.EXISTS);
        Thread.ofVirtual()
                .start(
                        () -> {
                            earlier.complete("ignored");
                            current.complete("private result");
                        })
                .join();
        request.end(System.nanoTime(), true);
        String report = request.finish();
        assertThat(report)
                .matches(
                        "VF_SESSION_READ 45 0 0 NONE READ:NO_COMPLETION:[0-9]+:0:0:0 "
                                + "EXISTS:MATCHED:[0-9]+:[0-9]+:[0-9]+:[0-9]+");
        String[] durations = report.substring(report.lastIndexOf(' ') + 1).split(":");
        assertThat(Long.parseLong(durations[2]))
                .isEqualTo(
                        Long.parseLong(durations[3])
                                + Long.parseLong(durations[4])
                                + Long.parseLong(durations[5]));
    }

    @Test
    void hashTimelineAndReadReportUseTheSameCallbackSnapshot() throws InterruptedException {
        var request = SessionCommandProbe.enter("49");
        try (var timings = mockStatic(ClaimIngressTiming.class)) {
            assertThat(SessionCommandProbe.forHashWrite()).isSameAs(request);
            var command = started(request, "HASH_WRITE", CommandType.HMSET);
            Thread.ofVirtual().start(() -> command.complete("private")).join();
            long end = System.nanoTime();
            request.end(end, true);
            String[] durations = request.finish().split(" ")[5].split(":");
            long callback = end - Long.parseLong(durations[5]);
            long sent = callback - Long.parseLong(durations[4]);
            timings.verify(
                    () ->
                            ClaimIngressTiming.hashWrite(
                                    end - Long.parseLong(durations[2]),
                                    sent,
                                    callback,
                                    end,
                                    false));
        }
    }

    @Test
    void standaloneHashWriteRetainsDispatchOnTimeoutButRejectsLateOrAmbiguousCallbacks() {
        try (var timings = mockStatic(ClaimIngressTiming.class)) {
            var request = SessionCommandProbe.forHashWrite();
            var late = started(request, "HASH_WRITE", CommandType.HSET);
            long end = System.nanoTime();
            request.end(end, false, true);
            assertThat(SessionCommandProbe.current()).isNull();
            late.complete("late");
            timings.verify(
                    () ->
                            ClaimIngressTiming.hashWrite(
                                    anyLong(),
                                    longThat(sent -> sent != 0),
                                    eq(0L),
                                    eq(end),
                                    eq(true)));

            var retry = SessionCommandProbe.forHashWrite();
            var command = started(retry, "HASH_WRITE", CommandType.HMSET);
            SessionCommandProbe.LISTENER.commandStarted(new CommandStartedEvent(command, 0));
            command.complete("private");
            retry.end(System.nanoTime(), true);
            assertThat(SessionCommandProbe.current()).isNull();
            timings.verify(
                    () ->
                            ClaimIngressTiming.hashWrite(
                                    anyLong(), eq(0L), eq(0L), anyLong(), eq(false)));
        }
    }

    @Test
    void doesNotInventTimingsForUnrelatedMultipleFailedOrReversedEvents() {
        var request = SessionCommandProbe.enter("46");
        started(request, "READ", CommandType.GET).complete("unrelated");
        request.end(System.nanoTime(), true);
        var first = started(request, "HASH_WRITE", CommandType.HMSET);
        SessionCommandProbe.LISTENER.commandStarted(new CommandStartedEvent(first, 0));
        first.complete("ignored");
        request.end(System.nanoTime(), true);
        started(request, "EXPIRE", CommandType.PEXPIREAT).cancel(false);
        request.end(System.nanoTime(), false);
        assertThat(request.finish())
                .matches(
                        "VF_SESSION_READ 46 0 0 NONE READ:NO_START:[0-9]+:0:0:0 "
                                + "HASH_WRITE:MULTIPLE:[0-9]+:0:0:0 EXPIRE:FAILED:[0-9]+:0:0:0");
        var reversed = new SessionCommandProbe.Call("READ", 100);
        reversed.starts = 1;
        reversed.dispatched = 120;
        reversed.completion = new SessionCommandProbe.Completion(150, true);
        assertThat(reversed.pairing(140, true, reversed.completion)).isEqualTo("UNORDERED");
    }

    @Test
    void steadyObservesOnlyTheFirstReadAndDoesNotProduceARequestReport() {
        var probe = SessionCommandProbe.enter("steady");
        started(probe, "RECEIPT_READ", CommandType.HGETALL).complete("ignored");
        probe.end(System.nanoTime(), true);
        assertThat(probe.resumeLine()).isNull();
        started(probe, "READ", CommandType.HGETALL).complete("private");
        probe.end(System.nanoTime(), true);
        var first = probe.resumeLine();
        assertThat(first).matches("VF_REDIS_RESUME -?[0-9]+ [0-9]+ [0-9]+");
        assertThat(SessionCommandProbe.current()).isNull();
        assertThat(probe.finish()).isNull();
        assertThat(probe.resumeLine()).isEqualTo(first);
    }

    @Test
    void resumeMatchesTheFirstReadInTheNumericReportWithoutReplacingItWithLaterReads() {
        var probe = SessionCommandProbe.enter("47");
        started(probe, "READ", CommandType.HGETALL).complete("private");
        long returned = System.nanoTime();
        probe.end(returned, true);
        String first = probe.resumeLine();
        started(probe, "READ", CommandType.HGETALL).complete("private");
        probe.end(System.nanoTime(), true);
        String detail = probe.finish();
        assertThat(detail).startsWith("VF_SESSION_READ 47 0 0 NONE READ:MATCHED:");
        String[] timing = detail.split(" ")[5].split(":");
        assertThat(probe.resumeLine())
                .isEqualTo(first)
                .isEqualTo(
                        "VF_REDIS_RESUME "
                                + (returned - Long.parseLong(timing[5]))
                                + " "
                                + timing[5]
                                + " "
                                + timing[4]);
    }

    @Test
    void lateCallbackAndSubsequentReadCannotSubstituteForAnUnpairedFirstRead() {
        for (var value : List.of("steady", "48")) {
            var probe = SessionCommandProbe.enter(value);
            var first = started(probe, "READ", CommandType.HGETALL);
            probe.end(System.nanoTime(), true);
            first.complete("late");
            started(probe, "READ", CommandType.HGETALL).complete("private");
            probe.end(System.nanoTime(), true);
            probe.finish();
            assertThat(probe.resumeLine()).isNull();
        }
    }

    private static AsyncCommand<Object, Object, Object> started(
            SessionCommandProbe request, String name, CommandType type) {
        var command = new AsyncCommand<>(new Command<>(type, null));
        request.begin(name, System.nanoTime());
        SessionCommandProbe.LISTENER.commandStarted(
                new CommandStartedEvent(new CommandWrapper<>(command), 0));
        return command;
    }
}

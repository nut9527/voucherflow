package com.example.voucherflow.queue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.example.voucherflow.queue.ClaimIngressTiming.SessionFailure;
import com.example.voucherflow.queue.ClaimIngressTiming.SessionOperation;
import jakarta.servlet.ServletOutputStream;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.Arrays;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

class ReceiptTimingTest {
    private final Logger log = (Logger) LoggerFactory.getLogger("vf.load.claimIngress");
    private final Level previous = log.getLevel();
    private final ListAppender<ILoggingEvent> records = new ListAppender<>();
    private final ClaimIngressTiming filter = new ClaimIngressTiming();
    private final MockHttpServletRequest request =
            new MockHttpServletRequest("POST", "/api/campaigns/7/claim");
    private final MockHttpServletResponse response = new MockHttpServletResponse();

    @BeforeEach
    void capture() {
        records.start();
        log.addAppender(records);
        log.setLevel(Level.DEBUG);
    }

    @AfterEach
    void restore() {
        log.detachAppender(records);
        records.stop();
        log.setLevel(previous);
        assertThat(ClaimIngressTiming.timingReceipt()).isFalse();
    }

    @Test
    void forwardsBytesAndSplitsTheWholeIntervalWithoutCountingSessionSavesTwice() throws Exception {
        filter.doFilter(
                request,
                response,
                (req, res) -> {
                    var http = (HttpServletResponse) res;
                    http.setStatus(202);
                    http.setHeader("X-Test", "receipt");
                    beginReceipt();
                    var stream = http.getOutputStream();
                    assertThat(http.getOutputStream()).isSameAs(stream);
                    stream.write(new byte[] {1, 2, 3}, 1, 2);
                    stream.write(4);
                    assertThat(response.isCommitted()).isFalse();
                    ClaimIngressTiming.sessionSaved(1);
                    stream.flush();
                    assertThat(response.isCommitted()).isTrue();
                    http.flushBuffer();
                    ClaimIngressTiming.sessionSaved(2);
                });
        assertThat(response.getStatus()).isEqualTo(202);
        assertThat(response.getHeader("X-Test")).isEqualTo("receipt");
        assertThat(response.getContentAsByteArray()).containsExactly(2, 3, 4);
        assertThat(records.list).hasSize(1);
        String message = records.list.getFirst().getFormattedMessage();
        assertThat(message).startsWith("VF_RECEIPT_NS ").contains(" VF_CLAIM_ROUTE 7 42 202 [");
        long[] values =
                Arrays.stream(message.split(" VF_CLAIM_ROUTE ")[0].split(" "))
                        .skip(1)
                        .mapToLong(Long::parseLong)
                        .toArray();
        assertThat(values).hasSize(13).endsWith(2L, 2L, 2L);
        assertThat(Arrays.stream(values).min().orElseThrow()).isNotNegative();
        assertThat(values[7]).isEqualTo(1);
        assertThat(values[8]).isEqualTo(2);
        assertThat(Arrays.stream(values, 0, 9).sum()).isEqualTo(values[9]);
    }

    @Test
    void recordsSignalOutputBeforeTheControllerBuildsTheReceipt() throws Exception {
        filter.doFilter(
                request,
                response,
                (req, res) -> {
                    ((HttpServletResponse) res).setStatus(202);
                    ClaimIngressTiming.resumed(1, 2, 3, 4, 5);
                    beginReceipt();
                    res.getOutputStream().write(1);
                    res.flushBuffer();
                });
        var message = records.list.getFirst().getFormattedMessage();
        assertThat(message).startsWith("VF_SIGNAL_NS 4 5 ").contains(" VF_INBOX_HTTP 0 0 1 2 3 ");
        var fields = message.split(" ");
        assertThat(Long.parseLong(fields[3])).isLessThanOrEqualTo(Long.parseLong(fields[15]));
    }

    @Test
    void disabledDiagnosticsKeepTheOriginalResponse() throws Exception {
        log.setLevel(Level.INFO);
        filter.doFilter(
                request,
                response,
                (req, res) -> {
                    assertThat(res).isSameAs(response);
                    ClaimIngressTiming.mark(ClaimIngressTiming.Stage.INBOX_COMMITTED);
                    assertThat(ClaimIngressTiming.timingReceipt()).isFalse();
                });
        assertThat(records.list).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void handledIoFailureIsNotAReceiptEvenIfStatusRemainsAccepted(boolean flushing)
            throws Exception {
        var stream = mock(ServletOutputStream.class);
        var failure = new IOException("disconnected");
        if (flushing) doThrow(failure).when(stream).flush();
        else doThrow(failure).when(stream).write(2);
        var broken =
                new MockHttpServletResponse() {
                    @Override
                    public ServletOutputStream getOutputStream() {
                        return stream;
                    }
                };
        filter.doFilter(
                request,
                broken,
                (req, res) -> {
                    ((HttpServletResponse) res).setStatus(202);
                    beginReceipt();
                    var out = res.getOutputStream();
                    out.write(1);
                    assertThatThrownBy(
                                    () -> {
                                        if (flushing) out.flush();
                                        else out.write(2);
                                    })
                            .isSameAs(failure);
                    ClaimIngressTiming.sessionSaveFailed(null, SessionFailure.OTHER, 0, 20);
                });
        assertFailure(flushing ? "FLUSH" : "WRITE", 202);
        assertThat(records.list.getFirst().getFormattedMessage())
                .startsWith(
                        "VF_SESSION_FAILURE SESSION_BEFORE_FLUSH UNKNOWN OTHER 0 20 VF_RECEIPT_FAILURE ");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void distinguishesSessionSaveFailuresBeforeAndAfterFirstFlush(boolean flushed)
            throws Exception {
        filter.doFilter(
                request,
                response,
                (req, res) -> {
                    ((HttpServletResponse) res).setStatus(flushed ? 202 : 500);
                    beginReceipt();
                    var out = res.getOutputStream();
                    out.write(1);
                    if (flushed) out.flush();
                    ClaimIngressTiming.sessionSaveFailed(
                            SessionOperation.EXISTS, SessionFailure.TIMEOUT, 50, 60);
                    ClaimIngressTiming.sessionSaved(60);
                });
        String stage = flushed ? "SESSION_AFTER_FLUSH" : "SESSION_BEFORE_FLUSH";
        assertFailure(stage, flushed ? 202 : 500);
        assertThat(records.list.getFirst().getFormattedMessage())
                .startsWith(
                        "VF_SESSION_FAILURE "
                                + stage
                                + " EXISTS TIMEOUT 50 60 VF_RECEIPT_FAILURE ");
    }

    @Test
    void capturesTheFirstFailedSaveInEachPhaseWithoutReplacingTheFirstReceiptFailure()
            throws Exception {
        filter.doFilter(
                request,
                response,
                (req, res) -> {
                    ((HttpServletResponse) res).setStatus(500);
                    beginReceipt();
                    ClaimIngressTiming.sessionSaveFailed(
                            SessionOperation.HASH_WRITE, SessionFailure.TIMEOUT, 50, 60);
                    ClaimIngressTiming.sessionSaveFailed(
                            SessionOperation.EXPIRE, SessionFailure.DATA_ACCESS, 2, 3);
                    res.getOutputStream().flush();
                    ClaimIngressTiming.sessionSaveFailed(null, SessionFailure.INVALIDATED, 0, 10);
                });
        assertFailure("SESSION_BEFORE_FLUSH", 500);
        assertThat(records.list.getFirst().getFormattedMessage())
                .startsWith(
                        "VF_SESSION_FAILURE SESSION_BEFORE_FLUSH HASH_WRITE TIMEOUT 50 60 "
                                + "VF_SESSION_FAILURE SESSION_AFTER_FLUSH UNKNOWN INVALIDATED 0 10 "
                                + "VF_RECEIPT_FAILURE SESSION_BEFORE_FLUSH VF_CLAIM_ROUTE ");
    }

    @ParameterizedTest
    @ValueSource(ints = {202, 500})
    void distinguishesMissingWriteFromErrorStatusAfterCommit(int status) throws Exception {
        filter.doFilter(
                request,
                response,
                (req, res) -> {
                    ((HttpServletResponse) res).setStatus(status);
                    beginReceipt();
                });
        assertFailure(status == 202 ? "NO_WRITE" : "STATUS", status);
    }

    private void assertFailure(String stage, int status) {
        assertThat(records.list).hasSize(1);
        assertThat(records.list.getFirst().getFormattedMessage())
                .contains("VF_RECEIPT_FAILURE " + stage + " VF_CLAIM_ROUTE 7 42 " + status + " [")
                .doesNotContain("disconnected", "VF_RECEIPT_NS");
    }

    @Test
    void partialResponsesKeepTheFailureStageAndRejectionsKeepOnlyTheRoute() throws Exception {
        var failure = new IOException("client disconnected");
        assertThatThrownBy(
                        () ->
                                filter.doFilter(
                                        request,
                                        response,
                                        (req, res) -> {
                                            ((HttpServletResponse) res).setStatus(202);
                                            beginReceipt();
                                            res.getOutputStream().write(1);
                                            throw failure;
                                        }))
                .isSameAs(failure);
        assertThat(ClaimIngressTiming.timingReceipt()).isFalse();
        filter.doFilter(
                request,
                new MockHttpServletResponse(),
                (req, res) -> {
                    ((HttpServletResponse) res).setStatus(429);
                    ClaimIngressTiming.identify(7, 43);
                    res.getOutputStream().write(2);
                });
        assertThat(records.list).hasSize(2);
        assertThat(records.list.getFirst().getFormattedMessage())
                .startsWith("VF_RECEIPT_FAILURE CHAIN VF_CLAIM_ROUTE 7 42 202 [");
        assertThat(records.list.getLast().getFormattedMessage())
                .startsWith("VF_CLAIM_ROUTE 7 43 429 [");
    }

    private static void beginReceipt() {
        ClaimIngressTiming.identify(7, 42);
        ClaimIngressTiming.mark(ClaimIngressTiming.Stage.INBOX_COMMITTED);
        ClaimIngressTiming.receipt().signed(1);
        ClaimIngressTiming.responseBuilt();
    }
}

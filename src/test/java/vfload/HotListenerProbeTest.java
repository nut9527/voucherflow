package vfload;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.StringReader;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.util.Map;
import org.junit.jupiter.api.Test;

class HotListenerProbeTest {
    private static BufferedReader rows(String text) {
        return new BufferedReader(new StringReader(text));
    }

    @Test
    void extractsOnlyNamedTcpCountersRegardlessOfColumnOrder() throws IOException {
        var counters =
                HotListenerProbe.counters(
                        rows(
                                """
                IpExt: ListenDrops
                IpExt: 9999
                TcpExt: ListenDrops PrivateField ListenOverflows SyncookiesSent TCPReqQFullDrop TCPReqQFullDoCookies
                TcpExt: 22 1234 4000000000 0 1 2
                """));
        assertThat(counters)
                .containsExactlyInAnyOrderEntriesOf(
                        Map.of(
                                "ListenDrops",
                                22L,
                                "ListenOverflows",
                                4_000_000_000L,
                                "SyncookiesSent",
                                0L,
                                "TCPReqQFullDrop",
                                1L,
                                "TCPReqQFullDoCookies",
                                2L));
    }

    @Test
    void distinguishesZeroFromBrokenOrMissingObservations() throws IOException {
        assertThat(
                        HotListenerProbe.counters(
                                rows("TcpExt: ListenDrops ListenOverflows\nTcpExt: 0")))
                .isEmpty();
        assertThat(HotListenerProbe.counters(rows("TcpExt: ListenDrops\nIpExt: 1"))).isEmpty();
        assertThat(
                        HotListenerProbe.counters(
                                rows("TcpExt: ListenDrops ListenOverflows\nTcpExt: n/a 0")))
                .containsOnlyKeys("ListenOverflows")
                .containsEntry("ListenOverflows", 0L);
        assertThat(
                        HotListenerProbe.listenQueue(
                                rows("1: 00000000:1F90 00000000:0000 0A 00000000:bad!"), 8080))
                .isNull();
    }

    @Test
    void usesListenerReceiveQueueForOnlyTheApiPortAndIgnoresOtherSocketStates() throws IOException {
        var table =
                """
                sl local_address rem_address st tx_queue rx_queue
                0: 00000000:1F91 00000000:0000 0A 00000031:00000020
                1: 00000000000000000000000000000000:1F90 00000000000000000000000000000000:0000 0A 00000037:0000000F
                2: 00000000:1F92 00000000:0000 01 00000001:00000002
                """;
        assertThat(HotListenerProbe.listenQueue(rows(table), 8080)).isEqualTo(15L);
        assertThat(HotListenerProbe.listenQueue(rows(table), 8081)).isEqualTo(32L);
        assertThat(HotListenerProbe.listenQueue(rows(table), 8082)).isNull();
        assertThat(
                        HotListenerProbe.listenQueue(
                                rows("1: 00000000:1F90 00000000:0000 0A 00000005:00000000"), 8080))
                .isZero();
    }

    @Test
    void classifiesWithoutReturningExceptionMessagesOrAssumingAllConnectErrorsAreRefusals() {
        assertThat(
                        HotListenerProbe.classify(
                                new ConnectException("Connection refused: private details")))
                .isEqualTo("REFUSED");
        assertThat(HotListenerProbe.classify(new SocketTimeoutException())).isEqualTo("TIMEOUT");
        assertThat(HotListenerProbe.classify(new IOException("Connection reset by peer")))
                .isEqualTo("RESET");
        assertThat(HotListenerProbe.classify(new ConnectException())).isEqualTo("IO_ERROR");
        assertThat(HotListenerProbe.classify(new SecurityException("private details")))
                .isEqualTo("UNAVAILABLE");
    }
}

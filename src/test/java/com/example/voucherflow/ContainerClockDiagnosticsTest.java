package com.example.voucherflow;

import static com.example.voucherflow.CommitClockEvidence.Phase.DURING;
import static org.assertj.core.api.Assertions.assertThat;

import com.example.voucherflow.QueuedClaimLoadCheck.ClientClock;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.ObjectMapper;

class ContainerClockDiagnosticsTest {
    @TempDir Path dir;
    final ObjectMapper json = new ObjectMapper();
    final ClientClock client = new ClientClock(100, 1_000_000_000);

    @Test
    void boundsMysqlAndRedisUsingTheirOwnTripsWithoutDroppingSlowOrFailedReadings()
            throws IOException {
        var c = new ContainerClockDiagnostics(List.of(), dir.resolve("missing"));
        c.mysql(99, 101, 1_000_003L);
        c.redis(DURING, 1_030_000_000L, 1_090_000_000L, 1_018_000L, null);
        c.redis(DURING, 1_000_000_000L, 1_000_100_000L, 999_900L, null);
        c.redis(DURING, 1_100_000_000L, 1_100_001_000L, null, "ERROR");
        var report = c.report(client, 1000, json);
        var db = report.driverMysql().readings().getFirst();
        assertThat(db.relativeMs()).isEqualTo(-1);
        assertThat(db.durationNanos()).isEqualTo(2);
        assertThat(db.lowerUs()).isEqualTo(-5);
        assertThat(db.upperUs()).isEqualTo(-2);
        assertThat(report.driverRedis().bounded()).isEqualTo(2);
        assertThat(report.driverRedis().over50Ms()).isOne();
        assertThat(report.redisAnchor().lowerUs()).isEqualTo(99);
        assertThat(report.redisAnchor().upperUs()).isEqualTo(200);
        assertThat(report.driverRedis().readings().getLast().reason()).isEqualTo("ERROR");
        assertThat(report.peers().get("missing").readings()).isEmpty();
    }

    @Test
    void separatesRoundsAndKeepsPeerTimeEvenWhenDriverOffsetsConflict() throws IOException {
        Path log = dir.resolve("hot");
        write(log, 0, 1, 2, 1L);
        var c = new ContainerClockDiagnostics(List.of(), log);
        c.redis(DURING, 1_010_000_000L, 1_010_010_000L, 1_000_000L, null);
        c.redis(DURING, 1_020_000_000L, 1_020_020_000L, 990_000L, null);
        write(log, 66, 1000, 1001, 1_000_251L);
        write(log, 1_000_000_066L, 2001, 2001, 2_000_251L);
        var s = c.report(client, 1000, json).peers().get("hot");
        assertThat(s.readings()).hasSize(2);
        assertThat(s.firstMs()).isEqualTo(10);
        assertThat(s.lastMs()).isEqualTo(1010);
        assertThat(s.readings().getFirst().lowerUs()).isEqualTo(-252);
        assertThat(s.readings().getFirst().upperUs()).isEqualTo(1749);
        assertThat(s.readings().getLast().wallMinusElapsedUs()).isEqualTo(1000);
    }

    @Test
    void missingAnchorDoesNotInventCoverageOrSilenceFailures() throws IOException {
        Path log = dir.resolve("worker");
        var c = new ContainerClockDiagnostics(List.of(log), dir.resolve("hot"));
        write(log, 1, 6, 5, 4L);
        write(log, 2, 7, 7, null);
        write(log, 3, 8, 9, 7001L);
        var s = c.report(client, 1000, json).peers().get("worker");
        assertThat(s.firstMs()).isNull();
        assertThat(s.bounded()).isOne();
        assertThat(s.readings())
                .extracting(ContainerClockDiagnostics.Reading::reason)
                .containsExactly("WALL_REVERSED", "NO_TIME", null);
    }

    private void write(Path file, long start, long before, long after, Long micros)
            throws IOException {
        Files.writeString(
                file,
                """
                INFO VF_LOAD_RESOURCES 100 {"peerClock":{"startNanos":%d,"endNanos":%d,"beforeMs":%d,"afterMs":%d,"redisMicros":%s,"reason":null}}
                """
                        .formatted(start, start + 90, before, after, micros),
                StandardOpenOption.CREATE,
                StandardOpenOption.APPEND);
    }
}

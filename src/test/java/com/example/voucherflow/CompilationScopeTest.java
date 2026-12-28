package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.ObjectMapper;

class CompilationScopeTest {
    @TempDir Path directory;
    private final ObjectMapper json = new ObjectMapper();

    @Test
    void onlyChangesTheHotApiJvmBeforeItsJarOrLauncher() {
        for (boolean tier1 : List.of(false, true)) {
            for (boolean resultsOnly : List.of(false, true)) {
                var command =
                        new ArrayList<>(
                                List.of("java", "-XX:ActiveProcessorCount=6", "-jar", "app.jar"));
                CompilationScope.configureApi(command, resultsOnly, tier1);
                if (tier1 && !resultsOnly)
                    assertThat(command.remove(1)).isEqualTo("-XX:TieredStopAtLevel=1");
                assertThat(command)
                        .containsExactly("java", "-XX:ActiveProcessorCount=6", "-jar", "app.jar");
            }
        }
    }

    @Test
    void verifiesActualHotWorkerStoreAndResultLevels() throws IOException {
        var hot = snapshot("hot-api", true, 4);
        var logs =
                List.of(
                        hot,
                        snapshot("worker-1", true, 4),
                        snapshot("store-api", true, 4),
                        snapshot("result-api", true, 4));
        assertThat(CompilationScope.report(logs, false, json).verified()).isTrue();
        assertThat(CompilationScope.report(logs, true, json).verified()).isFalse();
        snapshot("hot-api", true, 1);
        var observed = CompilationScope.report(logs, true, json);
        assertThat(observed.verified()).isTrue();
        assertThat(observed.peers()).hasSize(4);
        assertThat(CompilationScope.report(logs, false, json).verified()).isFalse();
        snapshot("result-api", true, 1);
        assertThat(CompilationScope.report(logs, true, json).verified()).isFalse();
    }

    @Test
    void onlyTheWorkerGroupUsesTheLowerTierDuringTheResultExperiment() throws IOException {
        var logs =
                List.of(
                        snapshot("hot-api", true, 4),
                        snapshot("store-api", true, 4),
                        snapshot("result-api", true, 4),
                        snapshot("worker-1", true, 1),
                        snapshot("worker-2", true, 1),
                        snapshot("worker-3", true, 1));
        assertThat(CompilationScope.report(logs, false, true, json).verified()).isTrue();
        assertThat(CompilationScope.report(logs, false, json).verified()).isFalse();
        snapshot("worker-3", true, 4);
        assertThat(CompilationScope.report(logs, false, true, json).verified()).isFalse();
    }

    @Test
    void verifiesEachApiIndependentlyOfTheWorkersForCapacityRuns() throws IOException {
        var logs =
                List.of(
                        snapshot("hot-api", true, 1),
                        snapshot("store-api", true, 1),
                        snapshot("result-api", true, 1),
                        snapshot("worker-1", true, 1));
        assertThat(CompilationScope.report(logs, false, true, true, json).verified()).isTrue();
        assertThat(CompilationScope.report(logs, false, true, json).verified()).isFalse();
        assertThat(CompilationScope.report(logs.subList(0, 2), false, true, true, json).verified())
                .isFalse();
        snapshot("result-api", true, 4);
        assertThat(CompilationScope.report(logs, false, true, true, json).verified()).isFalse();
    }

    @Test
    void rejectsAbsentDisabledOrInvalidPeerEvidence() throws IOException {
        var hot = snapshot("hot-api", false, 1);
        assertThat(CompilationScope.report(List.of(hot), true, json).verified()).isFalse();
        var worker = snapshot("worker", true, 4);
        assertThat(CompilationScope.report(List.of(worker), false, json).verified()).isFalse();
        snapshot("hot-api", true, 1);
        assertThat(
                        CompilationScope.report(
                                        List.of(hot, directory.resolve("missing.log")), true, json)
                                .verified())
                .isFalse();
        Files.writeString(
                worker,
                "VF_LOAD_RESOURCES 1 {\"tieredStopAtLevel\":\"4\",\"tieredCompilation\":true}\n");
        assertThat(CompilationScope.report(List.of(hot, worker), true, json).verified()).isFalse();
    }

    private Path snapshot(String name, boolean tiered, int level) throws IOException {
        return Files.writeString(
                directory.resolve("queued-" + name + ".log"),
                "log VF_LOAD_RESOURCES 123 {\"tieredCompilation\":"
                        + tiered
                        + ",\"tieredStopAtLevel\":"
                        + level
                        + "}\n");
    }
}

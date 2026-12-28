package com.example.voucherflow.support;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class MySqlTestConfigurationTest {
    private static final String NAME = "VoucherFlow-bench-0123456789abcdef0123456789abcdef";

    @Test
    void acceptsOnlyAnEmptyDedicatedDirectory(@TempDir Path parent) throws IOException {
        Path directory = Files.createDirectory(parent.toRealPath().resolve(NAME));
        assertThat(MySqlTestConfiguration.verifiedScratch(directory)).isEqualTo(directory);
        Path existing = Files.writeString(directory.resolve("auto.cnf"), "do not change");
        assertThatThrownBy(() -> MySqlTestConfiguration.verifiedScratch(directory))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(Files.readString(existing)).isEqualTo("do not change");
    }

    @Test
    void refusesGeneralDirectoriesRelativePathsAndTraversal(@TempDir Path parent)
            throws IOException {
        Path general = Files.createDirectory(parent.resolve("mysql"));
        for (Path invalid :
                new Path[] {
                    general,
                    Path.of(NAME),
                    parent.resolve(NAME),
                    general.resolve("..").resolve(NAME),
                    parent.resolve("VoucherFlow-bench-example")
                }) {
            assertThatThrownBy(() -> MySqlTestConfiguration.verifiedScratch(invalid))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }
}

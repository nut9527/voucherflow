package com.example.voucherflow.support;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.testcontainers.containers.BindMode;
import org.testcontainers.mysql.MySQLContainer;
import org.testcontainers.utility.DockerImageName;

/** 为集成测试创建隔离的 MySQL 数据库，并统一字符集与 UTC 时区。 */
@TestConfiguration(proxyBeanMethods = false)
public class MySqlTestConfiguration {
    @Bean
    @ServiceConnection
    MySQLContainer mysqlContainer() throws IOException {
        var mysql =
                isolatedMySql(
                        Boolean.getBoolean("vf.load.mysqlWriteHeadroom"),
                        Boolean.getBoolean("vf.load.mysqlGroupCommit"),
                        Integer.getInteger("vf.load.mysqlGroupNoDelayCount", 0));
        String scratch = System.getProperty("vf.load.mysqlScratch", "");
        if (!scratch.isBlank()) {
            Path directory = verifiedScratch(Path.of(scratch));
            mysql.withLabel("vf.mysql.scratch", directory.getFileName().toString())
                    .withFileSystemBind(
                            directory.toString(), "/var/lib/mysql", BindMode.READ_WRITE);
        }
        return mysql;
    }

    static MySQLContainer isolatedMySql(boolean writeHeadroom, boolean groupCommit, int threshold) {
        MySQLContainer mysql =
                new MySQLContainer(
                                DockerImageName.parse(
                                        "mysql@sha256:a81d043930e51745522bd5c430961cf8286f0a23f0a9a2a6e0108f7ea71b0902"))
                        .withDatabaseName("voucherflow_test")
                        .withUsername("vf_test")
                        .withPassword("isolated-test-password");
        var args =
                new java.util.ArrayList<>(
                        java.util.List.of(
                                "--default-time-zone=+00:00", "--character-set-server=utf8mb4"));
        if (writeHeadroom) {
            args.add("--innodb-buffer-pool-size=512M");
            args.add("--innodb-redo-log-capacity=512M");
        }
        if (groupCommit) {
            // Coalesce concurrent fsyncs on the disposable instance. Both logs remain synchronous.
            args.add("--innodb-log-writer-threads=OFF");
            args.add("--binlog-group-commit-sync-delay=2000");
            if (threshold > 0) args.add("--binlog-group-commit-sync-no-delay-count=" + threshold);
        }
        if (writeHeadroom || groupCommit) {
            args.add("--innodb-flush-log-at-trx-commit=1");
            args.add("--sync-binlog=1");
        }
        return mysql.withCommand(args.toArray(String[]::new));
    }

    // Never initialize an existing database or pass an arbitrary project directory to the image
    // entrypoint.
    static Path verifiedScratch(Path path) throws IOException {
        if (!path.isAbsolute()
                || !path.normalize().equals(path)
                || path.getFileName() == null
                || !path.getFileName().toString().matches("VoucherFlow-bench-[a-f0-9]{32}")
                || !Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS)
                || !path.toRealPath().equals(path)) {
            throw new IllegalArgumentException("Expected a fresh absolute benchmark directory");
        }
        try (var entries = Files.list(path)) {
            if (entries.findAny().isPresent())
                throw new IllegalArgumentException("Benchmark directory is not empty");
        }
        return path;
    }
}

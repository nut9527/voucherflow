package com.example.voucherflow.reconciliation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.voucherflow.VoucherFlowApplication;
import com.example.voucherflow.fulfillment.supplier.HttpSupplierClient;
import com.example.voucherflow.fulfillment.supplier.SupplierProtocol.IssueRequest;
import com.example.voucherflow.support.SessionApi;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.mysql.MySQLContainer;

/** 显式联调。独立供应商 JVM、两个 MySQL，首批提交后关闭平台应用再启动。 */
class SupplierStatementRestartCheck {
    private static final String ROOT = "/api/admin/reconciliation/statements";
    private final String secret = UUID.randomUUID().toString();
    private final String batch = UUID.randomUUID().toString();
    private final String advance = ROOT + "/" + batch + "/advance";

    @Test
    @Timeout(180)
    void resumeWithAnIndependentSupplier(@TempDir Path temp) throws Exception {
        Path jar =
                Path.of("supplier-simulator", "target", "supplier-simulator.jar").toAbsolutePath();
        assertThat(jar).as("先打包 supplier-simulator").isRegularFile();
        try (var db = mysql("vf_orders");
                var remote = mysql("vf_statements")) {
            Startables.deepStart(db, remote).join();
            int port;
            try (var socket = new ServerSocket(0, 0, InetAddress.getByName("127.0.0.1"))) {
                port = socket.getLocalPort();
            }
            var builder =
                    new ProcessBuilder(
                            Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                            "-Djava.io.tmpdir=" + temp,
                            "-Duser.home=" + temp,
                            "-jar",
                            jar.toString(),
                            "--server.address=127.0.0.1",
                            "--server.port=" + port);
            builder.directory(temp.toFile())
                    .redirectErrorStream(true)
                    .redirectOutput(temp.resolve("supplier.log").toFile());
            var env = builder.environment();
            env.put("SPRING_DATASOURCE_URL", remote.getJdbcUrl());
            env.put("SPRING_DATASOURCE_USERNAME", remote.getUsername());
            env.put("SPRING_DATASOURCE_PASSWORD", remote.getPassword());
            env.put("SUPPLIER_API_TOKEN", secret);
            env.put("SUPPLIER_CALLBACK_SECRET", secret);
            // 只有供应商端有记录，禁止向开发环境回调。
            env.put("SUPPLIER_CALLBACK_URL", "http://127.0.0.1:" + port + "/disabled");
            var process = builder.start();
            try {
                await().atMost(Duration.ofSeconds(45))
                        .ignoreExceptions()
                        .until(
                                () -> {
                                    try (var socket = new Socket("127.0.0.1", port)) {
                                        return socket.isConnected();
                                    }
                                });
                compare(db, port);
            } finally {
                process.destroy();
                if (!process.waitFor(8, TimeUnit.SECONDS))
                    process.destroyForcibly().waitFor(5, TimeUnit.SECONDS);
            }
        }
    }

    private void compare(MySQLContainer db, int port) throws Exception {
        var ids = Set.of(UUID.randomUUID().toString(), UUID.randomUUID().toString());
        long start = System.currentTimeMillis() - 60_000;
        Map<String, Object> request;
        try (var app = open(db, port)) {
            var api = admin(app);
            var client = app.getBean(HttpSupplierClient.class);
            for (String id : ids)
                assertThat(client.call(new IssueRequest(id, "coffee", id), "ISSUE").status())
                        .isEqualTo("SUCCEEDED");
            request =
                    Map.of(
                            "batchId",
                            batch,
                            "fromMs",
                            start,
                            "untilMs",
                            System.currentTimeMillis());
            api.call("POST", ROOT, request, 200);
            var first = api.call("POST", advance, null, 200);
            assertThat(first.path("lastLine").asLong()).isOne();
            assertThat(first.path("totalRows").asLong()).isEqualTo(2);
        }
        try (var app = open(db, port)) {
            var api = admin(app);
            assertThat(api.call("POST", ROOT, request, 200).path("lastLine").asLong()).isOne();
            // 两个管理员同时推进同一个已持久化的游标。
            var second = admin(app);
            try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
                var parallel = pool.submit(() -> second.call("POST", advance, null, 200));
                api.call("POST", advance, null, 200);
                parallel.get(15, TimeUnit.SECONDS);
            }
            var state = api.call("POST", advance, null, 200);
            for (int i = 0; i < 4 && !"COMPLETED".equals(state.path("state").asString()); i++)
                state = api.call("POST", advance, null, 200);
            assertThat(state.path("state").asString()).isEqualTo("COMPLETED");
            assertThat(state.path("checksum").asString())
                    .isEqualTo(state.path("rollingHash").asString());
            assertThat(state.path("differenceCount").asLong()).isEqualTo(2);
            var jdbc = app.getBean(JdbcTemplate.class);
            assertThat(
                            jdbc.queryForList(
                                    "SELECT request_no FROM supplier_statement_rows WHERE batch_id=?",
                                    String.class,
                                    batch))
                    .containsExactlyInAnyOrderElementsOf(ids);
            assertThat(
                            jdbc.queryForList(
                                    """
                SELECT request_no FROM supplier_statement_diffs WHERE batch_id=?
                AND diff_type='REMOTE_ONLY' AND order_id IS NULL AND repair_diff_id IS NULL
                """,
                                    String.class,
                                    batch))
                    .containsExactlyInAnyOrderElementsOf(ids);
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM user_vouchers", Long.class))
                    .isZero();
            System.out.println(
                    "STATEMENT_RESTART remote=2 resumeLine=1 remoteOnly=2 concurrentAdvances=2 repairable=0 issuedLocally=0");
        }
    }

    private MySQLContainer mysql(String db) {
        return new MySQLContainer("mysql:8.4.8")
                .withDatabaseName(db)
                .withCommand("--default-time-zone=+00:00", "--character-set-server=utf8mb4");
    }

    private ConfigurableApplicationContext open(MySQLContainer db, int port) {
        return new SpringApplicationBuilder(VoucherFlowApplication.class)
                .profiles("test")
                .run(
                        "--server.address=127.0.0.1",
                        "--server.port=0",
                        "--spring.datasource.url=" + db.getJdbcUrl(),
                        "--spring.datasource.username=" + db.getUsername(),
                        "--spring.datasource.password=" + db.getPassword(),
                        "--voucherflow.fulfillment.enabled=true",
                        "--voucherflow.fulfillment.worker-enabled=false",
                        "--voucherflow.fulfillment.base-url=http://127.0.0.1:" + port,
                        "--voucherflow.fulfillment.api-token=" + secret,
                        "--voucherflow.fulfillment.callback-secret=" + secret,
                        "--voucherflow.reconciliation.statement-page-size=1",
                        "--voucherflow.reconciliation.statement-grace-ms=0");
    }

    private SessionApi admin(ConfigurableApplicationContext app) throws Exception {
        var env = app.getEnvironment();
        return new SessionApi(
                "http://127.0.0.1:" + env.getRequiredProperty("local.server.port"),
                "admin-demo",
                env.getRequiredProperty("voucherflow.demo-users.admin-password"));
    }
}

package com.example.voucherflow.queue;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.user;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.example.voucherflow.VoucherFlowApplication;
import com.example.voucherflow.campaign.CampaignDtos.DraftRequest;
import com.example.voucherflow.campaign.CampaignService;
import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.campaign.model.ClaimMode;
import com.example.voucherflow.campaign.model.FulfillmentMode;
import com.example.voucherflow.identity.LoginPrincipal;
import com.example.voucherflow.identity.model.Role;
import com.example.voucherflow.redemption.RedemptionService;
import com.example.voucherflow.redemption.VoucherDtos.RedemptionReceipt;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.SimpleJdbcInsert;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import org.springframework.web.util.ContentCachingResponseWrapper;
import org.testcontainers.containers.Network;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.mysql.MySQLContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.json.JsonMapper;

/** 从同一份在途快照分别验证追平切换、仅备份恢复、原库下线后的跨文件日志恢复。 */
class SqlInboxRecoveryCheck {
    private static final String IMAGE =
            "mysql@sha256:a81d043930e51745522bd5c430961cf8286f0a23f0a9a2a6e0108f7ea71b0902";
    private static final JsonMapper JSON = JsonMapper.builder().findAndAddModules().build();
    private final String ticketSecret = UUID.randomUUID().toString();
    private final List<Attempt> clients = new ArrayList<>();
    private long sold, pending, control, store, clerk;
    private RedemptionReceipt redeemed;

    @Test
    @Timeout(235)
    void replicatedSwitchAndSnapshotRestoreWithPendingReceipts() throws Exception {
        try (var network = Network.newNetwork();
                var primary = database(network, 1);
                var replica = database(network, 2);
                var restore = database(network, 3);
                var replay = database(network, 4).withEnv("VF_BINLOG_RESTORE", "isolated")) {
            Startables.deepStart(primary, replica, restore, replay).get(100, SECONDS);
            // SOURCE_PASSWORD 长度上限为 32，去掉 UUID 分隔符，保留所有随机位。
            var password = UUID.randomUUID().toString().replace("-", "");
            sql(
                    primary,
                    "CREATE USER 'vf_repl'@'%' IDENTIFIED BY '"
                            + password
                            + "'; GRANT REPLICATION SLAVE ON *.* TO 'vf_repl'@'%'");
            byte[] dump;
            Position start;
            Instant snapshotAt;
            Instant fencedAt;
            Position stop;
            List<Segment> archive;
            long cutover;
            try (var context = application(primary)) {
                var app = new App(context);
                seed(app);
                // 将初始化、迁移和临时复制账号隔离在更早的日志中。快照起点前保留一条已备份的唯一记录。
                sql(primary, "FLUSH BINARY LOGS");
                app.customer("snapshot-edge");
                snapshotAt = Instant.now();
                dump = snapshot(primary);
                start = dumpPosition(dump);
                importSnapshot(replica, dump);
                sql(
                        replica,
                        "CHANGE REPLICATION SOURCE TO SOURCE_HOST='vf-db-1', SOURCE_USER='vf_repl',"
                                + " SOURCE_PASSWORD='"
                                + password
                                + "', GET_SOURCE_PUBLIC_KEY=1, SOURCE_CONNECT_RETRY=1,"
                                + " "
                                + start.sourceClause()
                                + "; START REPLICA");
                clients.add(app.submit(pending, "after-response", false));
                sql(primary, "FLUSH BINARY LOGS");
                clients.add(app.submit(pending, "after-disconnect", true));
                sql(primary, "FLUSH BINARY LOGS");
                app.customer("fence-edge");
                app.assertManifest(clients, 4);
                cutover = System.nanoTime();
                sql(primary, "SET GLOBAL super_read_only=ON");
                fencedAt = Instant.now();
                String[] end = sql(primary, "SHOW BINARY LOG STATUS").split("\\t");
                stop = new Position(end[0], Long.parseLong(end[1]));
                // 用已停写主库的文件和位置作为切换条件，不能仅凭延迟指标推断日志已应用。
                await().atMost(35, SECONDS)
                        .until(
                                () ->
                                        sql(
                                                        replica,
                                                        "SELECT SOURCE_POS_WAIT('"
                                                                + stop.file()
                                                                + "',"
                                                                + stop.offset()
                                                                + ",1)")
                                                .matches("[0-9]+"));
                sql(replica, "STOP REPLICA");
                // 封口后仅取快照和目标位点之间的连续文件，原库停止后才允许在新目标上重放。
                sql(primary, "FLUSH BINARY LOGS");
                archive = collect(primary, start, stop);
            }
            primary.stop();
            var switched = verify(replica, 2, cutover, clients);
            long started = System.nanoTime();
            importSnapshot(restore, dump);
            var restored = verify(restore, 3, started, clients.subList(0, 4));
            var replayed = restoreWithLogs(replay, dump, start, stop, archive);

            var evidence =
                    Map.of(
                            "snapshotStartedAt",
                            snapshotAt.toString(),
                            "snapshotPosition",
                            start.sourceClause(),
                            "sourceFencedAt",
                            fencedAt.toString(),
                            "sourcePosition",
                            stop.file() + ":" + stop.offset(),
                            "clients",
                            clients.stream().map(Attempt::summary).toList(),
                            "replicaSwitch",
                            switched,
                            "backupRestore",
                            restored,
                            "binlogRestore",
                            replayed);
            Path report = Path.of("target/sql-inbox-recovery/result.json");
            Files.createDirectories(report.getParent());
            Files.writeString(
                    report, JSON.writerWithDefaultPrettyPrinter().writeValueAsString(evidence));
        }
    }

    private void seed(App app) throws Exception {
        store =
                new SimpleJdbcInsert(app.jdbc)
                        .withTableName("stores")
                        .usingColumns("name")
                        .usingGeneratedKeyColumns("id")
                        .executeAndReturnKey(Map.of("name", "恢复演练门店"))
                        .longValue();
        clerk =
                new SimpleJdbcInsert(app.jdbc)
                        .withTableName("users")
                        .usingColumns("username", "password_hash", "role", "store_id")
                        .usingGeneratedKeyColumns("id")
                        .executeAndReturnKey(
                                Map.of(
                                        "username",
                                        "recovery-clerk",
                                        "password_hash",
                                        "unused",
                                        "role",
                                        "CLERK",
                                        "store_id",
                                        store))
                        .longValue();
        sold = app.publish(1);
        pending = app.publish(6);
        control = app.publish(2);
        clients.add(app.submit(sold, "redeemed", false));
        assertThat(app.processor.process(sold, 1)).isOne();
        redeemed = app.redeem();
        assertThat(redeemed.replayed()).isFalse();
        clients.add(app.submit(sold, "rejected", false));
        assertThat(app.processor.process(sold, 1)).isOne();
        assertThat(app.count("SELECT COUNT(*) FROM claim_inbox_sellouts WHERE campaign_id=?", sold))
                .isOne();
        // 顾客账号先于备份存在，备份后丢失的是申请，不是身份。
        for (String name :
                List.of(
                        "before-response",
                        "before-disconnect",
                        "after-response",
                        "after-disconnect",
                        "new-after-recovery")) app.customer(name);
        clients.add(app.submit(pending, "before-response", false));
        clients.add(app.submit(pending, "before-disconnect", true));
        app.assertManifest(clients, 2);
    }

    private Map<String, Object> verify(
            MySQLContainer db, int id, long started, List<Attempt> expected) throws Exception {
        try (var context = application(db)) {
            var app = new App(context);
            assertThat(app.count("SELECT @@server_id")).isEqualTo(id);
            app.assertManifest(expected, expected.size() - 2);
            // 仅在无缺口的独立活动试接新单，缺失的申请不自动重发。
            Attempt fresh = app.submit(control, "new-after-recovery", false);
            long accepting = elapsed(started);
            var missing = new ArrayList<Map<String, Object>>();
            for (var client : clients) {
                if (expected.contains(client)) {
                    app.check(client, client.campaign == pending ? "QUEUED" : client.finalStatus());
                } else {
                    app.mvc
                            .perform(
                                    get("/api/me/claims/by-campaign/{campaign}", pending)
                                            .with(user(client.principal())))
                            .andExpect(status().isNotFound());
                    missing.add(client.summary());
                }
            }
            long lookedUp = elapsed(started);
            var all = new ArrayList<>(expected);
            all.add(fresh);
            assertThat(app.processor.process(pending, 16)).isEqualTo(expected.size() - 2);
            assertThat(app.processor.process(control, 16)).isOne();
            assertThat(app.processor.process(pending, 16)).isZero();
            for (var client : all) app.check(client, client.finalStatus());
            var replay = app.redeem();
            assertThat(replay.replayed()).isTrue();
            assertThat(replay.id()).isEqualTo(redeemed.id());
            assertThat(replay.createdAt()).isEqualTo(redeemed.createdAt());
            assertThat(replay.operatorId()).isEqualTo(redeemed.operatorId());
            assertThat(replay.storeId()).isEqualTo(redeemed.storeId());
            assertThat(replay.voucherId()).isEqualTo(redeemed.voucherId());
            admissionClosed(app, fresh);
            app.assertManifest(all, 0);
            app.checkBooks(all.size());
            return Map.of(
                    "newAdmissionMs",
                    accepting,
                    "originalLookupCompletedMs",
                    lookedUp,
                    "retainedLedgerCheckedMs",
                    elapsed(started),
                    "missing",
                    missing,
                    "recoveredOriginals",
                    expected.size(),
                    "newAdmission",
                    fresh.summary(),
                    "recoveredAll",
                    missing.isEmpty(),
                    "remainingOccupiedSlots",
                    0,
                    "decisions",
                    all.size(),
                    "issued",
                    all.size() - 1);
        }
    }

    private void admissionClosed(App app, Attempt fresh) throws Exception {
        assertThat(app.count("SELECT COUNT(*) FROM claim_inbox_sellouts WHERE campaign_id=?", sold))
                .isOne();
        app.mvc
                .perform(
                        post("/api/campaigns/{id}/claim", sold)
                                .with(user(fresh.principal()))
                                .with(csrf()))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("OUT_OF_STOCK"));
    }

    private record Attempt(
            long campaign,
            String alias,
            long owner,
            String receipt,
            Instant sent,
            Instant finished) {
        LoginPrincipal principal() {
            return new LoginPrincipal(owner, alias, Role.USER, null);
        }

        String claim() {
            return ClaimCommand.idFor(campaign, owner).toString();
        }

        String finalStatus() {
            return alias.equals("rejected") ? "REJECTED" : "FULFILLED";
        }

        Map<String, Object> summary() {
            return Map.of(
                    "campaign",
                    campaign,
                    "userAlias",
                    alias,
                    "outcome",
                    receipt.isEmpty() ? "DISCONNECTED" : "202",
                    "receivedClaimId",
                    receipt,
                    "committedClaimId",
                    claim(),
                    "sentAt",
                    sent.toString(),
                    "finishedAt",
                    finished.toString());
        }
    }

    private final class App {
        final ConfigurableApplicationContext context;
        final JdbcTemplate jdbc;
        final ClaimInboxProcessor processor;
        final MockMvc mvc;

        App(ConfigurableApplicationContext context) {
            this.context = context;
            jdbc = context.getBean(JdbcTemplate.class);
            processor = context.getBean(ClaimInboxProcessor.class);
            mvc =
                    MockMvcBuilders.webAppContextSetup((WebApplicationContext) context)
                            .apply(springSecurity())
                            .build();
        }

        long count(String sql, Object... args) {
            return jdbc.queryForObject(sql, Long.class, args);
        }

        long publish(int stock) {
            return as(
                    new LoginPrincipal(
                            count("SELECT id FROM users WHERE username='admin-demo'"),
                            "admin-demo",
                            Role.ADMIN,
                            null),
                    () -> {
                        var campaigns = context.getBean(CampaignService.class);
                        Instant now = Instant.now();
                        var draft =
                                campaigns.create(
                                        new DraftRequest(
                                                "恢复演练",
                                                "",
                                                stock,
                                                now.minusSeconds(5),
                                                now.plusSeconds(600),
                                                now.plusSeconds(1200),
                                                FulfillmentMode.LOCAL,
                                                null,
                                                null,
                                                null,
                                                store,
                                                "饮品",
                                                "到店兑换",
                                                ClaimMode.QUEUED,
                                                2,
                                                ClaimDispatch.SQL_INBOX));
                        long campaign = Long.parseLong(draft.id());
                        campaigns.publish(campaign);
                        return campaign;
                    });
        }

        RedemptionReceipt redeem() {
            String code =
                    jdbc.queryForObject(
                            "SELECT redemption_code FROM user_vouchers WHERE campaign_id=?",
                            String.class,
                            sold);
            return as(
                    new LoginPrincipal(clerk, "recovery-clerk", Role.CLERK, null),
                    () -> context.getBean(RedemptionService.class).redeemByCode(code));
        }

        void customer(String name) {
            jdbc.update(
                    "INSERT INTO users(username,password_hash,role) VALUES (?,'unused','USER')",
                    name);
        }

        Attempt submit(long campaign, String alias, boolean drop) throws Exception {
            if (campaign == sold) customer(alias);
            long owner = count("SELECT id FROM users WHERE username=?", alias);
            var request =
                    post("/api/campaigns/{id}/claim", campaign)
                            .with(csrf())
                            .with(user(new LoginPrincipal(owner, alias, Role.USER, null)));
            var sent = Instant.now();
            String receipt = "";
            if (drop) {
                var disconnected =
                        MockMvcBuilders.webAppContextSetup((WebApplicationContext) context)
                                .addFilters(
                                        (req, res, chain) -> {
                                            var buffered =
                                                    new ContentCachingResponseWrapper(
                                                            (HttpServletResponse) res);
                                            chain.doFilter(req, buffered);
                                            assertThat(buffered.getStatus()).isEqualTo(202);
                                            assertThat(buffered.getContentSize()).isPositive();
                                            throw new IOException("disconnected before receipt");
                                        })
                                .apply(springSecurity())
                                .build();
                assertThatThrownBy(() -> disconnected.perform(request))
                        .isInstanceOf(IOException.class)
                        .hasMessage("disconnected before receipt");
            } else {
                byte[] body =
                        mvc.perform(request)
                                .andExpect(status().isAccepted())
                                .andReturn()
                                .getResponse()
                                .getContentAsByteArray();
                receipt = JSON.readTree(body).path("data").path("claimId").asString();
                assertThat(receipt).isEqualTo(ClaimCommand.idFor(campaign, owner).toString());
            }
            return new Attempt(campaign, alias, owner, receipt, sent, Instant.now());
        }

        void check(Attempt client, String status) throws Exception {
            String url =
                    client.receipt.isEmpty()
                            ? "/api/me/claims/by-campaign/" + client.campaign
                            : "/api/me/claims/" + client.receipt;
            mvc.perform(get(url).with(user(client.principal())))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.data.claimId").value(client.claim()))
                    .andExpect(jsonPath("$.data.status").value(status));
        }

        void assertManifest(List<Attempt> clients, int outstanding) {
            var db = jdbc.queryForList("SELECT claim_id FROM claim_inbox", String.class);
            assertThat(db)
                    .containsExactlyInAnyOrderElementsOf(
                            clients.stream().map(Attempt::claim).toList());
            assertThat(count("SELECT COUNT(*) FROM claim_inbox WHERE status='PENDING'"))
                    .isEqualTo(outstanding);
            assertThat(count("SELECT COUNT(*) FROM claim_inbox_slots WHERE occupied=1"))
                    .isEqualTo(outstanding);
        }

        void checkBooks(int decisions) throws Exception {
            assertThat(count("SELECT COUNT(*) FROM claim_results")).isEqualTo(decisions);
            assertThat(count("SELECT COUNT(*) FROM claim_results WHERE rejection='OUT_OF_STOCK'"))
                    .isOne();
            assertThat(count("SELECT COUNT(*) FROM fulfillment_orders")).isEqualTo(decisions - 1);
            assertThat(count("SELECT COUNT(*) FROM redemption_records")).isOne();
            assertThat(
                            count(
                                    """
                    SELECT COUNT(*) FROM claim_inbox i
                    JOIN claim_results d ON d.claim_id=i.claim_id AND d.campaign_id=i.campaign_id AND d.user_id=i.user_id
                    JOIN fulfillment_orders o ON o.id=d.order_id AND o.campaign_id=i.campaign_id AND o.user_id=i.user_id
                    JOIN stock_ledger l ON l.order_id=o.id AND l.entry_type='LOCAL_ISSUE'
                    JOIN user_vouchers v ON v.order_id=o.id AND v.user_id=o.user_id AND v.campaign_id=o.campaign_id
                    JOIN notifications n ON n.order_id=o.id AND n.user_id=o.user_id AND n.voucher_id=v.id
                    """))
                    .isEqualTo(decisions - 1);
            var admin =
                    new LoginPrincipal(
                            count("SELECT id FROM users WHERE username='admin-demo'"),
                            "admin-demo",
                            Role.ADMIN,
                            null);
            for (long campaign : List.of(sold, pending, control)) {
                mvc.perform(
                                get("/api/admin/campaigns/{id}/stats/diagnostics", campaign)
                                        .with(user(admin)))
                        .andExpect(status().isOk())
                        .andExpect(jsonPath("$.data.consistent").value(true));
            }
        }
    }

    private static long elapsed(long started) {
        return (System.nanoTime() - started) / 1_000_000;
    }

    private static <T> T as(LoginPrincipal principal, Supplier<T> operation) {
        SecurityContextHolder.getContext()
                .setAuthentication(
                        UsernamePasswordAuthenticationToken.authenticated(
                                principal, null, principal.getAuthorities()));
        try {
            return operation.get();
        } finally {
            SecurityContextHolder.clearContext();
        }
    }

    private ConfigurableApplicationContext application(MySQLContainer db) {
        return new SpringApplicationBuilder(VoucherFlowApplication.class)
                .profiles("test")
                .run(
                        "--server.address=127.0.0.1",
                        "--server.port=0",
                        "--spring.datasource.url=" + db.getJdbcUrl(),
                        "--spring.datasource.username=" + db.getUsername(),
                        "--spring.datasource.password=" + db.getPassword(),
                        "--voucherflow.inventory.local-buckets=1",
                        "--voucherflow.inventory.single-ledger=true",
                        "--voucherflow.inventory.unit-pool-publication-enabled=true",
                        "--voucherflow.messaging.inbox-producer-enabled=true",
                        "--voucherflow.messaging.inbox-worker-enabled=false",
                        "--voucherflow.messaging.inbox-route-enabled=true",
                        "--voucherflow.messaging.inbox-sellout-enabled=true",
                        "--voucherflow.messaging.ticket-secret=" + ticketSecret,
                        "--voucherflow.messaging.inbox-capacity-per-campaign=8",
                        "--voucherflow.messaging.enabled=false",
                        "--voucherflow.cache.enabled=false",
                        "--voucherflow.session-store=jdbc",
                        "--voucherflow.rate-limit.enabled=false",
                        "--voucherflow.fulfillment.enabled=false");
    }

    private static MySQLContainer database(Network network, int id) {
        return new MySQLContainer(DockerImageName.parse(IMAGE))
                .withNetwork(network)
                .withNetworkAliases("vf-db-" + id)
                .withDatabaseName("vf_recovery")
                .withUsername("vf_test")
                .withPassword(UUID.randomUUID().toString())
                .withCommand(
                        "--default-time-zone=+00:00",
                        "--character-set-server=utf8mb4",
                        "--server-id=" + id,
                        "--log-bin=mysql-bin",
                        "--sync-binlog=1");
    }

    private static String sql(MySQLContainer db, String command) throws Exception {
        var result =
                db.execInContainer(
                        "sh",
                        "-ec",
                        "MYSQL_PWD=\"$MYSQL_ROOT_PASSWORD\" mysql -uroot --batch --skip-column-names -e \"$1\"",
                        "vf-recovery",
                        command);
        if (result.getExitCode() != 0) {
            var error = Pattern.compile("ERROR [0-9]+ \\([A-Z0-9]+\\)").matcher(result.getStderr());
            // 复制配置中包含临时凭据。只报告数据库错误编号和 SQLSTATE。
            throw new AssertionError(
                    "MySQL replication command: "
                            + (error.find() ? error.group() : "exit " + result.getExitCode()));
        }
        return result.getStdout().trim();
    }

    private static byte[] snapshot(MySQLContainer db) throws Exception {
        var result =
                db.execInContainer(
                        "sh",
                        "-ec",
                        "MYSQL_PWD=\"$MYSQL_ROOT_PASSWORD\" mysqldump -uroot --single-transaction --source-data=2 "
                                + "--no-tablespaces --skip-add-drop-table --set-gtid-purged=OFF vf_recovery > /tmp/vf.sql");
        assertThat(result.getExitCode()).as("snapshot").isZero();
        return db.copyFileFromContainer("/tmp/vf.sql", InputStream::readAllBytes);
    }

    private record Position(String file, long offset) {
        Position {
            if (!file.matches("mysql-bin\\.[0-9]{6}") || offset < 4)
                throw new IllegalArgumentException("Invalid recovery position");
        }

        String sourceClause() {
            return "SOURCE_LOG_FILE='" + file + "', SOURCE_LOG_POS=" + offset;
        }
    }

    private record Segment(String file, byte[] bytes, String checksum) {}

    private static Position dumpPosition(byte[] dump) {
        var point =
                Pattern.compile(
                                "SOURCE_LOG_FILE='(mysql-bin\\.[0-9]{6})',\\s*SOURCE_LOG_POS=(\\d+)")
                        .matcher(new String(dump, StandardCharsets.UTF_8));
        assertThat(point.find()).as("snapshot binlog position").isTrue();
        return new Position(point.group(1), Long.parseLong(point.group(2)));
    }

    private static List<Segment> collect(MySQLContainer primary, Position start, Position stop)
            throws Exception {
        var files = new ArrayList<Segment>();
        for (String row : sql(primary, "SHOW BINARY LOGS").lines().toList()) {
            var fields = row.split("\\t");
            String file = fields[0];
            if (file.compareTo(start.file()) < 0 || file.compareTo(stop.file()) > 0) continue;
            assertThat(file).matches("mysql-bin\\.[0-9]{6}");
            byte[] bytes =
                    primary.copyFileFromContainer(
                            "/var/lib/mysql/" + file, InputStream::readAllBytes);
            assertThat(bytes.length).as("sealed log size").isEqualTo(Integer.parseInt(fields[1]));
            var digest = MessageDigest.getInstance("SHA-256").digest(bytes);
            files.add(new Segment(file, bytes, HexFormat.of().formatHex(digest)));
        }
        assertThat(files).hasSize(3);
        assertThat(files.getFirst().file()).isEqualTo(start.file());
        assertThat(files.getLast().file()).isEqualTo(stop.file());
        // 目标事务结束后还有轮转事件，文件长度不是重放截止位点。
        assertThat((long) files.getLast().bytes().length).isGreaterThan(stop.offset());
        return files;
    }

    private static void stage(
            MySQLContainer target, String directory, List<Segment> archive, boolean omitMiddle)
            throws Exception {
        assertThat(target.execInContainer("mkdir", "-p", directory).getExitCode()).isZero();
        var manifest = new StringBuilder();
        for (var log : archive) {
            if (!omitMiddle || log != archive.get(1)) {
                target.copyFileToContainer(
                        Transferable.of(log.bytes()), directory + "/" + log.file());
            }
            manifest.append(log.checksum()).append("  ").append(log.file()).append('\n');
        }
        target.copyFileToContainer(
                Transferable.of(manifest.toString().getBytes(StandardCharsets.UTF_8)),
                directory + "/checksums.sha256");
    }

    private static void replay(
            MySQLContainer target, String directory, Position start, Position stop, boolean valid)
            throws Exception {
        var result =
                target.execInContainer(
                        "/bin/bash",
                        "/tmp/replay-binlog.sh",
                        directory,
                        start.file(),
                        Long.toString(start.offset()),
                        stop.file(),
                        Long.toString(stop.offset()),
                        "vf_recovery");
        var output = result.getStderr() + "\n" + result.getStdout();
        var diagnostics =
                Pattern.compile(
                                "VF_BINLOG_ERROR=[A-Za-z0-9_-]+|(?:ERROR |VF_REPLICA_(?:IO|SQL)=)[0-9]+")
                        .matcher(output)
                        .results()
                        .map(match -> match.group())
                        .toList();
        if (valid) {
            assertThat(result.getExitCode()).as("archive replay %s", diagnostics).isZero();
            assertThat(output.contains("VF_BINLOG_REPLAY=OK"))
                    .as("successful replay marker")
                    .isTrue();
        } else {
            assertThat(result.getExitCode())
                    .as("reject incomplete archive or invalid position")
                    .isNotZero();
            assertThat(diagnostics).as("script rejected the requested replay").isNotEmpty();
            assertThat(output.contains("VF_BINLOG_REPLAY=OK")).isFalse();
        }
    }

    private Map<String, Object> restoreWithLogs(
            MySQLContainer target,
            byte[] dump,
            Position start,
            Position stop,
            List<Segment> archive)
            throws Exception {
        // 跨平台复制同一份运维脚本，所有原始归档只放在临时容器和本测试进程内存中。
        var tool =
                Files.readString(Path.of("scripts/recovery/replay-binlog.sh"))
                        .replace("\r\n", "\n");
        target.copyFileToContainer(
                Transferable.of(tool.getBytes(StandardCharsets.UTF_8)), "/tmp/replay-binlog.sh");
        var directory = "/tmp/vf-archive";
        stage(target, directory, archive, false);
        stage(target, "/tmp/vf-gap", archive, true);
        long started = System.nanoTime();
        importSnapshot(target, dump);
        long imported = System.nanoTime() - started;

        // 缺段、超界均须在任何事务写入前中止，不能把部分重放的目标当作干净快照再试。
        String original = sql(target, "SHOW BINARY LOG STATUS");
        replay(target, "/tmp/vf-gap", start, stop, false);
        assertThat(sql(target, "SHOW BINARY LOG STATUS")).isEqualTo(original);
        // 补回同名的一段，但内容受损，不能只凭文件名和文件数判定完整。
        Segment middle = archive.get(1);
        byte[] broken = middle.bytes().clone();
        broken[broken.length / 2] ^= 1;
        target.copyFileToContainer(Transferable.of(broken), "/tmp/vf-gap/" + middle.file());
        replay(target, "/tmp/vf-gap", start, stop, false);
        assertThat(sql(target, "SHOW BINARY LOG STATUS")).isEqualTo(original);
        replay(
                target,
                directory,
                start,
                new Position(stop.file(), stop.offset() + 1_048_576L),
                false);
        assertThat(sql(target, "SHOW BINARY LOG STATUS")).isEqualTo(original);
        assertThat(sql(target, "SELECT COUNT(*) FROM vf_recovery.claim_inbox")).isEqualTo("4");

        // 恢复计时包含导入快照与正向重放，剔除人为构造坏归档并验证拒绝的时间。
        long replayStart = System.nanoTime();
        replay(target, directory, start, stop, true);
        long replayMs = elapsed(replayStart);
        assertThat(sql(target, "SHOW REPLICA STATUS").isEmpty())
                .as("no surviving replication channel")
                .isTrue();
        assertThat(
                        sql(
                                target,
                                "SELECT COUNT(*) FROM vf_recovery.users "
                                        + "WHERE username IN ('snapshot-edge','fence-edge')"))
                .isEqualTo("2");
        var report = new LinkedHashMap<>(verify(target, 4, replayStart - imported, clients));
        report.put("segments", archive.stream().map(Segment::file).toList());
        report.put("snapshotImportMs", imported / 1_000_000);
        report.put("logReplayMs", replayMs);
        report.put("missingSegmentRejected", true);
        report.put("corruptSegmentRejected", true);
        report.put("outOfRangeRejected", true);
        return report;
    }

    private static void importSnapshot(MySQLContainer db, byte[] dump) throws Exception {
        db.copyFileToContainer(Transferable.of(dump), "/tmp/vf.sql");
        var result =
                db.execInContainer(
                        "sh",
                        "-ec",
                        "MYSQL_PWD=\"$MYSQL_ROOT_PASSWORD\" mysql -uroot vf_recovery < /tmp/vf.sql");
        assertThat(result.getExitCode()).as("restore into empty database").isZero();
    }
}

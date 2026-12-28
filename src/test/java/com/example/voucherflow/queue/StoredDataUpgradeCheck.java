package com.example.voucherflow.queue;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.voucherflow.VoucherFlowApplication;
import com.example.voucherflow.infrastructure.RocketMqRuntime;
import com.example.voucherflow.support.IsolatedRocketMq;
import com.example.voucherflow.support.SessionApi;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.mysql.MySQLContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** 停写时从 V17 快照回退到空白实例。恢复营业后仅回退入口和新草稿策略，绝不覆盖新记录。 */
class StoredDataUpgradeCheck {
    private static final JsonMapper JSON = JsonMapper.builder().findAndAddModules().build();
    private static final String CLAIMS = "/api/me/claims/";
    private final String signingKey = UUID.randomUUID().toString();
    private final String pass = UUID.randomUUID().toString();
    private final Map<String, Object> evidence = new LinkedHashMap<>();

    @Test
    @Timeout(240)
    void restoreBeforeWritesThenRollBackRoutingWithoutLosingAcceptedClaims() throws Exception {
        try (var db = database();
                var restored = database();
                var redis = new GenericContainer<>("redis:7.4.2-alpine").withExposedPorts(6379);
                var broker = new IsolatedRocketMq()) {
            Startables.deepStart(db, restored, redis).get(80, SECONDS);
            broker.start();
            var sql = jdbc(db);
            migrate(sql, 17);
            var oldSql = legacyReceipt(4);
            var oldBroker = legacyReceipt(3);
            seed(sql, oldSql);
            // 老主题正文没有 engineVersion。停写前发出，直到升级完成才启动消费者。
            var body =
                    JSON.writeValueAsString(
                            Map.of("campaignId", 3, "userId", 2, "submittedAt", Instant.now()));
            assertThat(
                            broker.admin(
                                    "sendMessage",
                                    "-n",
                                    "namesrv:9876",
                                    "-t",
                                    RocketMqRuntime.TOPIC,
                                    "-p",
                                    body))
                    .contains("SEND_OK");
            String pending = unresolvedSupplier(sql);
            verifyStored(sql, pending, oldSql);
            byte[] snapshot = snapshot(db);
            for (int version = 18; version <= 23; version++) {
                migrate(sql, version);
                verifyStored(sql, pending, oldSql);
                assertThat(count(sql, "SELECT COUNT(*) FROM claim_inbox_sellouts")).isZero();
            }
            assertThat(count(sql, "SELECT COUNT(*) FROM broker_claim_admissions")).isZero();
            // 回退副本不启动应用、消费者或回调。核实版本、原订单和申请后封存，不与升级库并发营业。
            restore(restored, snapshot);
            var prior = jdbc(restored);
            assertVersion(prior, 17);
            verifyStored(prior, pending, oldSql);
            assertThat(
                            count(
                                    prior,
                                    """
                    SELECT COUNT(*) FROM information_schema.tables
                    WHERE table_schema=DATABASE() AND table_name='claim_inbox_sellouts'
                    """))
                    .isZero();
            restored.stop();
            evidence.put("versions", List.of(17, 18, 19, 20, 21, 22, 23));
            evidence.put(
                    "restoredBeforeWrites",
                    Map.of(
                            "version",
                            17,
                            "pendingInbox",
                            1,
                            "unboundVouchers",
                            1,
                            "unresolvedSupplier",
                            1,
                            "brokerConsumerStarted",
                            false));

            int gatewayPort;
            SessionApi admin, customer, other;
            long created;
            String firstRedemption, oldOrder;
            JsonNode newReceipt;
            try (var store = application(db, redis, broker, false, false);
                    var hot = application(db, redis, broker, true, false);
                    var gateway = Gateway.start(0, store, hot)) {
                gatewayPort = gateway.port();
                admin = new SessionApi(gateway.url(), "operator", pass);
                customer = new SessionApi(gateway.url(), "owner", pass);
                other = new SessionApi(gateway.url(), "other", pass);
                awaitOrder(sql, 3, 2);
                oldOrder = checkFulfilled(customer, oldBroker);
                checkClaim(customer.call("GET", oldSql.path(), null, 200), oldSql.id(), "QUEUED");
                other.call("GET", oldSql.path() + "/wait", null, 404, oldSql.headers());
                var worker = store.getBean(ClaimInboxProcessor.class);
                assertThat(worker.process(4, 8)).isOne();
                checkFulfilled(customer, oldSql);
                String rejected = submit(other, 4).path("claimId").asString();
                assertThat(worker.process(4, 8)).isOne();
                var refusal = other.call("GET", CLAIMS + rejected, null, 200);
                checkClaim(refusal, rejected, "REJECTED");
                assertThat(refusal.path("reason").asString()).isEqualTo("OUT_OF_STOCK");
                assertThat(
                                count(
                                        sql,
                                        "SELECT COUNT(*) FROM claim_inbox_sellouts WHERE campaign_id=4"))
                        .isOne();
                var oldVoucher = customer.call("GET", "/api/me/vouchers/1", null, 200);
                assertThat(oldVoucher.path("storeId").isNull()).isTrue();
                assertThat(oldVoucher.path("redemptionCode").isNull()).isTrue();
                firstRedemption = redeem(admin, false);
                created = publish(admin, "SQL_INBOX");
                newReceipt = submit(customer, created);
                String path = newReceipt.path("statusUrl").asString();
                assertThat(path).isEqualTo("/hot" + CLAIMS + newReceipt.path("claimId").asString());
                assertRoute(customer, path, "hot", "QUEUED");
                assertThat(count(sql, "SELECT COUNT(*) FROM claim_inbox WHERE status='PENDING'"))
                        .isOne();
                evidence.put(
                        "afterUpgrade",
                        Map.of(
                                "oldBrokerConsumed",
                                true,
                                "oldInboxFulfilled",
                                true,
                                "crossUserDenied",
                                true,
                                "newDefault",
                                "SQL_INBOX",
                                "selloutMarked",
                                true));
            }

            // 普通入口沿用原网关地址和 Redis 会话，关闭分流后热门 API 不再启动。
            try (var store = application(db, redis, broker, false, true);
                    var gateway = Gateway.start(gatewayPort, store, null)) {
                assertThat(gateway.port()).isEqualTo(gatewayPort);
                awaitOrder(sql, created, 2);
                var path = newReceipt.path("statusUrl").asString();
                assertRoute(customer, path, "normal", "FULFILLED");
                var issued =
                        customer.call(
                                "GET",
                                newReceipt.path("resultWaitUrl").asString(),
                                null,
                                200,
                                Map.of("X-Claim-Ticket", newReceipt.path("ticket").asString()));
                checkClaim(issued, newReceipt.path("claimId").asString(), "FULFILLED");
                assertThat(submit(customer, created).path("claimId").asString())
                        .isEqualTo(newReceipt.path("claimId").asString());
                assertThat(checkFulfilled(customer, oldBroker)).isEqualTo(oldOrder);
                checkFulfilled(customer, oldSql);
                assertThat(submit(customer, 4).path("claimId").asString()).isEqualTo(oldSql.id());
                var outsider = new SessionApi(gateway.url(), "late", pass);
                var blocked =
                        outsider.exchange(
                                "POST",
                                "/api/campaigns/4/claim",
                                null,
                                Map.of(),
                                BodyHandlers.ofString());
                assertThat(blocked.statusCode()).isEqualTo(409);
                assertThat(JSON.readTree(blocked.body()).path("code").asString())
                        .isEqualTo("OUT_OF_STOCK");
                assertThat(redeem(admin, true)).isEqualTo(firstRedemption);
                assertThat(unresolvedSupplier(sql)).isEqualTo(pending);
                var supplier =
                        customer.call("GET", "/api/me/fulfillments/by-campaign/2", null, 200);
                assertThat(supplier.path("fulfillmentStatus").asString()).isEqualTo("UNKNOWN");
                assertThat(supplier.path("orderId").asString()).isEqualTo("2");

                submit(other, created);
                awaitOrder(sql, created, 3);
                await().atMost(35, SECONDS).until(store.getBean(RocketMqRuntime.class)::ready);
                // 原消息在 V21 之前投递，已有决定可直接找回，不应伪造历史确认。
                assertThat(submit(customer, 3).path("claimId").asString())
                        .isEqualTo(oldBroker.id());
                long brokerCampaign = publish(admin, "BROKER");
                var freshBroker = submit(customer, brokerCampaign);
                awaitOrder(sql, brokerCampaign, 2);
                var found =
                        customer.call("GET", CLAIMS + "by-campaign/" + brokerCampaign, null, 200);
                checkClaim(found, freshBroker.path("claimId").asString(), "FULFILLED");
                checkBooks(sql, admin, created, brokerCampaign);
                evidence.put(
                        "afterRollback",
                        Map.of(
                                "route",
                                "normal",
                                "newDefault",
                                "BROKER",
                                "oldSession",
                                true,
                                "prefixedReceipt",
                                true,
                                "sameRedemption",
                                true,
                                "unresolvedSupplierPreserved",
                                true,
                                "newClaimsOnExistingSql",
                                1,
                                "newClaimsOnBroker",
                                1));
            }
        }
        var directory = Files.createDirectories(Path.of("target", "stored-data-upgrade"));
        Files.writeString(
                directory.resolve("result.json"),
                JSON.writerWithDefaultPrettyPrinter().writeValueAsString(evidence));
    }

    private record Receipt(String id, String signature) {
        String path() {
            return CLAIMS + id;
        }

        Map<String, String> headers() {
            return Map.of("X-Claim-Ticket", signature);
        }
    }

    // 冻结 V17 的编号、票据、旧地址契约，不通过新应用重新签发。
    private Receipt legacyReceipt(long campaign) throws Exception {
        String id =
                UUID.nameUUIDFromBytes(("claim:" + campaign + ":2").getBytes(US_ASCII)).toString();
        var mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(signingKey.getBytes(US_ASCII), "HmacSHA256"));
        byte[] signature = mac.doFinal((id + ":2").getBytes(US_ASCII));
        return new Receipt(id, Base64.getUrlEncoder().withoutPadding().encodeToString(signature));
    }

    private void seed(JdbcTemplate sql, Receipt oldSql) {
        String hash = new BCryptPasswordEncoder().encode(pass);
        sql.update(
                """
                INSERT INTO users(id,username,password_hash,role)
                VALUES(1,'operator',?,'ADMIN'),(2,'owner',?,'USER'),(3,'other',?,'USER'),(4,'late',?,'USER')
                """,
                hash,
                hash,
                hash,
                hash);
        new ResourceDatabasePopulator(new ClassPathResource("upgrade/stored-v17.sql"))
                .execute(sql.getDataSource());
        sql.update(
                """
                INSERT INTO claim_inbox(claim_id,campaign_id,user_id,slot_id,accepted_at,status,available_at)
                VALUES(?,4,2,1,UTC_TIMESTAMP(3),'PENDING',UTC_TIMESTAMP(3))
                """,
                oldSql.id());
    }

    private static String unresolvedSupplier(JdbcTemplate sql) {
        return sql.queryForObject(
                """
                SELECT o.request_no FROM fulfillment_orders o JOIN fulfillment_attempts a ON a.order_id=o.id
                JOIN campaign_stock_buckets s ON s.campaign_id=o.campaign_id
                WHERE o.id=2 AND o.status='UNKNOWN' AND o.next_action='QUERY' AND o.job_state='READY'
                  AND o.attempt_count=1 AND a.action='ISSUE' AND o.issue_attempts=1 AND s.reserved_stock=1
                """,
                String.class);
    }

    private static void verifyStored(JdbcTemplate sql, String pending, Receipt original) {
        assertThat(unresolvedSupplier(sql)).isEqualTo(pending);
        assertThat(
                        count(
                                sql,
                                """
                SELECT COUNT(*) FROM user_vouchers WHERE id=1 AND order_id=1 AND status='UNUSED'
                  AND store_id IS NULL AND redemption_code IS NULL
                """))
                .isOne();
        assertThat(
                        sql.queryForObject(
                                """
                SELECT i.claim_id FROM claim_inbox i JOIN claim_inbox_slots s USING(campaign_id,slot_id)
                WHERE i.campaign_id=4 AND i.user_id=2 AND i.status='PENDING' AND s.occupied=TRUE
                """,
                                String.class))
                .isEqualTo(original.id());
        assertThat(
                        count(
                                sql,
                                """
                SELECT COUNT(*) FROM campaigns WHERE id=3 AND claim_dispatch='BROKER' AND claim_engine_version=1
                """))
                .isOne();
        assertThat(count(sql, "SELECT COUNT(*) FROM claim_results")).isZero();
    }

    private static void assertRoute(
            SessionApi customer, String path, String expected, String status) throws Exception {
        var response = customer.exchange("GET", path, null, Map.of(), BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValue("X-VF-Route")).contains(expected);
        assertThat(JSON.readTree(response.body()).path("data").path("status").asString())
                .isEqualTo(status);
    }

    private static void awaitOrder(JdbcTemplate sql, long campaign, long owner) {
        await().atMost(40, SECONDS)
                .until(
                        () ->
                                count(
                                                sql,
                                                """
                SELECT COUNT(*) FROM claim_results r JOIN fulfillment_orders o ON o.id=r.order_id
                WHERE r.campaign_id=? AND r.user_id=? AND o.status='FULFILLED'
                """,
                                                campaign,
                                                owner)
                                        == 1);
    }

    private static void checkClaim(JsonNode result, String id, String status) {
        assertThat(result.path("claimId").asString()).isEqualTo(id);
        assertThat(result.path("status").asString()).isEqualTo(status);
    }

    private static String checkFulfilled(SessionApi user, Receipt receipt) throws Exception {
        var status = user.call("GET", receipt.path(), null, 200);
        var waited = user.call("GET", receipt.path() + "/wait", null, 200, receipt.headers());
        checkClaim(status, receipt.id(), "FULFILLED");
        checkClaim(waited, receipt.id(), "FULFILLED");
        assertThat(waited.path("orderId").asString())
                .isEqualTo(status.path("orderId").asString())
                .isNotBlank();
        assertThat(waited.path("voucherId").asString())
                .isEqualTo(status.path("voucherId").asString())
                .isNotBlank();
        return waited.path("orderId").asString();
    }

    private static String redeem(SessionApi admin, boolean replayed) throws Exception {
        var result = admin.call("POST", "/api/vouchers/1/redeem", null, 200);
        assertThat(result.path("replayed").asBoolean()).isEqualTo(replayed);
        assertThat(result.path("voucherId").asString()).isEqualTo("1");
        return result.path("id").asString();
    }

    private static JsonNode submit(SessionApi user, long campaign) throws Exception {
        return user.call("POST", "/api/campaigns/" + campaign + "/claim", null, 202);
    }

    private static long publish(SessionApi admin, String dispatch) throws Exception {
        var now = Instant.now();
        var draft =
                Map.of(
                        "storeId",
                        1,
                        "name",
                        "upgrade",
                        "totalStock",
                        3,
                        "claimMode",
                        "QUEUED",
                        "fulfillmentMode",
                        "LOCAL",
                        "redeemableItem",
                        "Coffee",
                        "usageRules",
                        "In store",
                        "startAt",
                        now.minusSeconds(60),
                        "endAt",
                        now.plusSeconds(1800),
                        "redeemEndAt",
                        now.plusSeconds(3600));
        long campaign = admin.call("POST", "/api/admin/campaigns", draft, 201).path("id").asLong();
        var active = admin.call("POST", "/api/admin/campaigns/" + campaign + "/publish", null, 200);
        assertThat(active.path("claimDispatch").asString()).isEqualTo(dispatch);
        assertThat(active.path("claimEngineVersion").asInt())
                .isEqualTo("BROKER".equals(dispatch) ? 1 : 2);
        return campaign;
    }

    private void checkBooks(JdbcTemplate sql, SessionApi admin, long created, long brokerCampaign)
            throws Exception {
        assertVersion(sql, 23);
        for (long id : List.of(1L, 2L, 3L, 4L, created, brokerCampaign)) {
            var report =
                    admin.call(
                            "GET", "/api/admin/campaigns/" + id + "/stats/diagnostics", null, 200);
            assertThat(report.path("consistent").asBoolean()).as("campaign %s", id).isTrue();
        }
        assertThat(
                        count(
                                sql,
                                "SELECT COUNT(*) FROM campaigns WHERE id=? AND claim_dispatch='SQL_INBOX'",
                                created))
                .isOne();
        assertThat(count(sql, "SELECT COUNT(*) FROM claim_inbox WHERE status='DONE'")).isEqualTo(4);
        assertThat(count(sql, "SELECT COUNT(*) FROM claim_inbox_slots WHERE occupied=TRUE"))
                .isZero();
        assertThat(count(sql, "SELECT COUNT(*) FROM claim_inbox_sellouts WHERE campaign_id=4"))
                .isOne();
        assertThat(count(sql, "SELECT COUNT(*) FROM broker_claim_admissions WHERE campaign_id=3"))
                .isZero();
        assertThat(
                        count(
                                sql,
                                """
                SELECT COUNT(*) FROM broker_claim_admissions a JOIN claim_results r USING(claim_id,campaign_id,user_id)
                WHERE a.campaign_id=? AND a.confirmed_at IS NOT NULL AND r.order_id IS NOT NULL
                """,
                                brokerCampaign))
                .isOne();
        assertThat(count(sql, "SELECT COUNT(*) FROM claim_results")).isEqualTo(6);
        assertThat(count(sql, "SELECT COUNT(*) FROM fulfillment_orders")).isEqualTo(7);
        assertThat(count(sql, "SELECT COUNT(*) FROM user_vouchers")).isEqualTo(6);
        assertThat(count(sql, "SELECT COUNT(*) FROM redemption_records")).isOne();
        evidence.put(
                "books",
                Map.of(
                        "consistentCampaigns",
                        6,
                        "decisions",
                        6,
                        "orders",
                        7,
                        "vouchers",
                        6,
                        "occupiedSlots",
                        0,
                        "redemptions",
                        1,
                        "version",
                        23,
                        "legacyBrokerConfirmationsInvented",
                        0,
                        "newBrokerConfirmations",
                        1));
    }

    private static int count(JdbcTemplate sql, String query, Object... args) {
        return sql.queryForObject(query, Integer.class, args);
    }

    private static MySQLContainer database() {
        return new MySQLContainer("mysql:8.4")
                .withDatabaseName("vf_upgrade")
                .withUsername("vf_test")
                .withPassword(UUID.randomUUID().toString())
                .withCommand("--default-time-zone=+00:00", "--character-set-server=utf8mb4");
    }

    private static JdbcTemplate jdbc(MySQLContainer db) {
        return new JdbcTemplate(
                new DriverManagerDataSource(db.getJdbcUrl(), db.getUsername(), db.getPassword()));
    }

    private static void migrate(JdbcTemplate sql, int version) {
        Flyway.configure()
                .dataSource(sql.getDataSource())
                .target(Integer.toString(version))
                .load()
                .migrate();
        assertVersion(sql, version);
    }

    private static void assertVersion(JdbcTemplate sql, int version) {
        assertThat(count(sql, "SELECT COUNT(*) FROM flyway_schema_history WHERE success=TRUE"))
                .isEqualTo(version);
        assertThat(count(sql, "SELECT MAX(CAST(version AS UNSIGNED)) FROM flyway_schema_history"))
                .isEqualTo(version);
    }

    private static byte[] snapshot(MySQLContainer db) throws Exception {
        var dump =
                db.execInContainer(
                        "sh",
                        "-ec",
                        """
                MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysqldump -uroot --single-transaction --no-tablespaces \
                  --set-gtid-purged=OFF --skip-add-drop-table vf_upgrade >/tmp/stored.sql
                """);
        assertThat(dump.getExitCode()).as("snapshot").isZero();
        return db.copyFileFromContainer("/tmp/stored.sql", java.io.InputStream::readAllBytes);
    }

    private static void restore(MySQLContainer db, byte[] dump) throws Exception {
        db.copyFileToContainer(Transferable.of(dump), "/tmp/stored.sql");
        var restored =
                db.execInContainer(
                        "sh",
                        "-ec",
                        """
                MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot vf_upgrade </tmp/stored.sql
                """);
        assertThat(restored.getExitCode()).as("fresh database restore").isZero();
    }

    private ConfigurableApplicationContext application(
            MySQLContainer db,
            GenericContainer<?> redis,
            IsolatedRocketMq broker,
            boolean hot,
            boolean rollback) {
        return new SpringApplicationBuilder(VoucherFlowApplication.class)
                .profiles("test")
                .run(
                        "--server.address=127.0.0.1",
                        "--server.port=0",
                        "--spring.datasource.url=" + db.getJdbcUrl(),
                        "--spring.datasource.username=" + db.getUsername(),
                        "--spring.datasource.password=" + db.getPassword(),
                        "--spring.data.redis.host=" + redis.getHost(),
                        "--spring.data.redis.port=" + redis.getMappedPort(6379),
                        "--voucherflow.session-store=redis",
                        "--voucherflow.demo-users.enabled=false",
                        "--voucherflow.fulfillment.enabled=false",
                        "--voucherflow.messaging.endpoints=" + broker.endpoint(),
                        "--voucherflow.messaging.enabled=" + !hot,
                        "--voucherflow.messaging.consumer-threads=1",
                        "--voucherflow.messaging.ticket-secret=" + signingKey,
                        "--voucherflow.messaging.result-wait-enabled=true",
                        "--voucherflow.messaging.inbox-sellout-enabled=true",
                        "--voucherflow.messaging.inbox-capacity-per-campaign=4",
                        "--voucherflow.messaging.inbox-producer-enabled=true",
                        "--voucherflow.messaging.inbox-route-enabled=true",
                        "--voucherflow.messaging.sql-default=" + !rollback,
                        "--voucherflow.messaging.integrated-claim-flow=" + !rollback,
                        "--voucherflow.messaging.issue-values=" + !rollback,
                        "--voucherflow.messaging.inbox-worker-enabled=" + rollback,
                        "--voucherflow.inventory.local-buckets=1",
                        "--voucherflow.inventory.single-ledger=true",
                        "--voucherflow.inventory.unit-pool-publication-enabled=true");
    }

    // 使用项目实际网关。回退时关闭分流并重用原端口，旧客户端无需重登或改写 URL。
    private record Gateway(Process process, int port) implements AutoCloseable {
        private static final String START =
                """
                import { gateway } from './deploy/gateway/server.mjs';
                const [, port, normal, hot] = process.argv;
                const origin = p => 'http://127.0.0.1:' + p;
                const server = gateway({store: origin(normal), hot: origin(hot), routing: hot !== '0'});
                server.listen(Number(port), '127.0.0.1', () => {
                    console.log(server.address().port);
                    process.stdin.once('end', () => { server.close(); server.closeAllConnections(); });
                    process.stdin.resume();
                });
                """;

        String url() {
            return "http://127.0.0.1:" + port;
        }

        static Gateway start(
                int port, ConfigurableApplicationContext store, ConfigurableApplicationContext hot)
                throws Exception {
            var node =
                    new ProcessBuilder(
                                    "node",
                                    "--input-type=module",
                                    "-e",
                                    START,
                                    String.valueOf(port),
                                    store.getEnvironment().getRequiredProperty("local.server.port"),
                                    hot == null
                                            ? "0"
                                            : hot.getEnvironment()
                                                    .getRequiredProperty("local.server.port"))
                            .redirectError(ProcessBuilder.Redirect.DISCARD)
                            .start();
            try {
                var reader = node.inputReader();
                await().atMost(10, SECONDS).until(() -> reader.ready() || !node.isAlive());
                return new Gateway(node, Integer.parseInt(reader.readLine()));
            } catch (Throwable ex) {
                node.destroyForcibly();
                throw ex;
            }
        }

        @Override
        public void close() throws Exception {
            process.getOutputStream().close();
            if (!process.waitFor(5, SECONDS)) process.destroyForcibly().waitFor(5, SECONDS);
        }
    }
}

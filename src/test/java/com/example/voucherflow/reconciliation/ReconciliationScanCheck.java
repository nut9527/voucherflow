package com.example.voucherflow.reconciliation;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.voucherflow.fulfillment.FulfillmentProperties;
import com.example.voucherflow.fulfillment.SupplierEvidenceService;
import com.example.voucherflow.reconciliation.DifferenceClassifier.Observation;
import com.example.voucherflow.support.MySqlIntegrationTest;
import java.time.Clock;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.PreparedStatementCreator;
import org.springframework.jdbc.core.PreparedStatementSetter;
import org.springframework.jdbc.core.ResultSetExtractor;
import org.springframework.jdbc.core.SqlProvider;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.mysql.MySQLContainer;
import tools.jackson.databind.ObjectMapper;

/** 显式运行。保留正式租约、账目快照和游标提交，只切换本地复查策略。 */
@TestPropertySource(
        properties = {
            "voucherflow.reconciliation.worker-enabled=false",
            "voucherflow.reconciliation.batch-size=200"
        })
class ReconciliationScanCheck extends MySqlIntegrationTest {
    @Autowired private MySQLContainer database;
    @Autowired private TransactionTemplate tx;
    @Autowired private ObjectMapper json;
    @Autowired private ReconciliationProperties properties;
    @Autowired private FulfillmentProperties fulfillment;
    @Autowired private SupplierEvidenceService supplier;
    @Autowired private LocalReconciliationService local;
    @Autowired private DifferenceClassifier classifier;
    @Autowired private Clock clock;

    @Test
    void compareIndexPlans() {
        long large = seed(jdbc, testStoreId(), 10_000);
        long small = seed(jdbc, testStoreId(), 401);
        jdbc.queryForList("ANALYZE TABLE fulfillment_orders");
        for (long campaign : List.of(large, small)) {
            var ids =
                    jdbc.queryForList(
                            "SELECT id FROM fulfillment_orders WHERE campaign_id=? ORDER BY id",
                            Long.class,
                            campaign);
            int limit = properties.getBatchSize();
            int last = (ids.size() - 1) / limit;
            for (int page : List.of(0, last / 2, last)) {
                int start = page * limit;
                long cursor = start == 0 ? 0 : ids.get(start - 1);
                Object[] parameters = {campaign, cursor, ids.getLast(), limit};
                var expected = ids.subList(start, Math.min(start + limit, ids.size()));
                // 仅在隔离库的计划对照中指定索引，先核对结果集合与顺序。
                for (String index : List.of("auto", "ix_order_campaign_id", "PRIMARY")) {
                    String hint = index.equals("auto") ? "" : " FORCE INDEX (" + index + ")";
                    String sql =
                            "SELECT * FROM fulfillment_orders"
                                    + hint
                                    + " WHERE campaign_id=? AND id>? AND id<=? ORDER BY id LIMIT ?";
                    assertThat(jdbc.query(sql, (rs, row) -> rs.getLong("id"), parameters))
                            .containsExactlyElementsOf(expected);
                    String plan =
                            jdbc.queryForObject("EXPLAIN ANALYZE " + sql, String.class, parameters);
                    System.out.printf(
                            "RECON_INDEX size=%d page=%d cursor=%d upper=%d rows=%d index=%s plan=%s%n",
                            ids.size(),
                            page + 1,
                            cursor,
                            ids.getLast(),
                            expected.size(),
                            index,
                            plan.replace('\n', ' '));
                }
            }
        }
    }

    @Test
    void compare() {
        var monitor =
                new JdbcTemplate(
                        new DriverManagerDataSource(
                                database.getJdbcUrl(), "root", database.getPassword()));
        int rounds = Integer.getInteger("vf.recon.rounds", 3);
        for (String n : System.getProperty("vf.recon.sizes", "401,10000,100000").split(",")) {
            int size = Integer.parseInt(n);
            long campaign = seed(jdbc, testStoreId(), size);
            long upper =
                    jdbc.queryForObject(
                            "SELECT MAX(id) FROM fulfillment_orders WHERE campaign_id=?",
                            Long.class,
                            campaign);
            // 在大样本尾部放入一笔逾期履约，确保比较的差异明细非空。
            if (size > 401) {
                jdbc.update(
                        """
                        UPDATE fulfillment_orders o JOIN user_vouchers v ON v.order_id=o.id
                        SET o.expires_at=o.completed_at,v.expires_at=o.completed_at WHERE o.id=?
                        """,
                        upper);
            }
            assertThat(local.inspect(campaign).consistent()).isTrue();
            explain(campaign, size, upper);
            for (int round = 1; round <= rounds; round++) {
                boolean firstBatch = round % 2 == 0;
                var first = run(monitor, campaign, upper, size, round, firstBatch);
                var second = run(monitor, campaign, upper, size, round, !firstBatch);
                assertThat(second).isEqualTo(first);
            }
        }
    }

    private ReconciliationStore store(JdbcTemplate db, boolean batch) {
        if (batch) return new ReconciliationStore(db, tx, json, properties, fulfillment);
        return new ReconciliationStore(db, tx, json, properties, fulfillment) {
            @Override
            public Map<Long, Observation> localOrders(List<Observation> page) {
                // 保持旧版逐单读取与每十单续租的先后顺序。
                return new HashMap<>() {
                    @Override
                    public Observation get(Object key) {
                        return order((Long) key);
                    }
                };
            }
        };
    }

    private List<String> run(
            JdbcTemplate monitor, long campaign, long upper, int size, int round, boolean batch) {
        var db = new MeasuredJdbc(jdbc);
        var store = store(db, batch);
        var worker =
                new ReconciliationWorker(
                        store, supplier, local, classifier, tx, json, properties, clock);
        long run = store.create(campaign);
        String arm = batch ? "B" : "A";
        int pages = (size + properties.getBatchSize() - 1) / properties.getBatchSize();
        var start = Server.read(monitor);
        long active = 0;
        for (int i = 1; i <= pages; i++) {
            long begin = System.nanoTime();
            var lease = store.claim().orElseThrow();
            worker.process(lease);
            active += System.nanoTime() - begin;
            assertThat(lease.id()).isEqualTo(run);
            if (i % 50 == 0)
                System.out.printf(
                        "RECON_PROGRESS size=%d round=%d arm=%s pages=%d%n", size, round, arm, i);
        }
        var server = Server.read(monitor).minus(start);
        var done = store.run(run);
        assertThat(done.state()).isEqualTo("COMPLETED");
        assertThat(done.lastSeenId()).isEqualTo(Long.toString(upper));
        assertThat(done.upperOrderId()).isEqualTo(done.lastSeenId());
        assertThat(done.scannedCount()).isEqualTo(size);
        assertThat(db.pages).isEqualTo(pages);
        assertThat(db.reads).isEqualTo(batch ? pages : size);
        assertThat(server.count()).isEqualTo(db.reads);
        assertThat(server.sent()).isEqualTo(size);
        var differences =
                jdbc.queryForList(
                        """
                SELECT CONCAT_WS('/',order_id,diff_type,state,observed_revision,supplier_version)
                FROM reconciliation_diffs WHERE run_id=? ORDER BY order_id,diff_type
                """,
                        String.class,
                        run);
        if (size > 401)
            assertThat(differences).containsExactly(upper + "/LATE_FULFILLMENT/REVIEW_ONLY/1/0");
        else assertThat(differences).isEmpty();
        System.out.printf(
                "RECON_CHECK size=%d round=%d arm=%s activeNs=%d pageSql=%d pageNs=%d "
                        + "reviewSql=%d reviewNs=%d dbSql=%d dbReviewPs=%d sentRows=%d examinedRows=%d "
                        + "cursor=%s upper=%s scanned=%d diffs=%s%n",
                size,
                round,
                arm,
                active,
                db.pages,
                db.pageNs,
                db.reads,
                db.reviewNs,
                server.count(),
                server.ps(),
                server.sent(),
                server.examined(),
                done.lastSeenId(),
                done.upperOrderId(),
                done.scannedCount(),
                differences);
        return differences;
    }

    private static final class MeasuredJdbc extends JdbcTemplate {
        int pages, reads;
        long pageNs, reviewNs;

        MeasuredJdbc(JdbcTemplate original) {
            super(original.getDataSource());
        }

        @Override
        public <T> T query(
                PreparedStatementCreator creator,
                PreparedStatementSetter setter,
                ResultSetExtractor<T> reader) {
            String sql = creator instanceof SqlProvider provider ? provider.getSql() : null;
            long begin = System.nanoTime();
            T result = super.query(creator, setter, reader);
            long elapsed = System.nanoTime() - begin;
            if (sql != null && sql.contains("FROM fulfillment_orders")) {
                if (sql.contains("ORDER BY id LIMIT")) {
                    pages++;
                    pageNs += elapsed;
                } else if (!sql.contains("MAX(id)")) {
                    reads++;
                    reviewNs += elapsed;
                }
            }
            return result;
        }
    }

    private record Server(long count, long ps, long sent, long examined) {
        static Server read(JdbcTemplate monitor) {
            return monitor.queryForObject(
                    """
                    SELECT SUM(COUNT_STAR),SUM(SUM_TIMER_WAIT),SUM(SUM_ROWS_SENT),SUM(SUM_ROWS_EXAMINED)
                    FROM performance_schema.events_statements_summary_by_digest
                    WHERE SCHEMA_NAME=DATABASE()
                      AND LOWER(REPLACE(REPLACE(DIGEST_TEXT,'`',''),' ','')) LIKE 'select%fromfulfillment_orderswhereid%'
                    """,
                    (rs, i) ->
                            new Server(rs.getLong(1), rs.getLong(2), rs.getLong(3), rs.getLong(4)));
        }

        Server minus(Server prior) {
            return new Server(
                    count - prior.count,
                    ps - prior.ps,
                    sent - prior.sent,
                    examined - prior.examined);
        }
    }

    private void explain(long campaign, int size, long upper) {
        var page =
                store(jdbc, true)
                        .page(new ReconciliationStore.Lease(0, campaign, 0, upper, "", null));
        var ids = page.stream().map(Observation::id).toList();
        String initial =
                jdbc.queryForObject(
                        """
                EXPLAIN ANALYZE SELECT * FROM fulfillment_orders WHERE campaign_id=? AND id>? AND id<=?
                ORDER BY id LIMIT ?
                """,
                        String.class,
                        campaign,
                        0,
                        upper,
                        properties.getBatchSize());
        String one =
                jdbc.queryForObject(
                        "EXPLAIN ANALYZE SELECT * FROM fulfillment_orders WHERE id=?",
                        String.class,
                        ids.getFirst());
        String many =
                new NamedParameterJdbcTemplate(jdbc)
                        .queryForObject(
                                "EXPLAIN ANALYZE " + ReconciliationStore.LOCAL_ORDERS_SQL,
                                Map.of("ids", ids),
                                String.class);
        System.out.printf(
                "RECON_PLAN size=%d page=%s single=%s batch=%s%n",
                size, initial.replace('\n', ' '), one.replace('\n', ' '), many.replace('\n', ' '));
        for (boolean batch : List.of(false, true)) {
            var store = store(jdbc, batch);
            // 同一连接对同一页单独测量，下行字节减去一次空采样开销。
            long bytes =
                    tx.execute(
                            status -> {
                                long empty = sent();
                                long start = sent();
                                var rows = store.localOrders(page);
                                for (var row : page) assertThat(rows.get(row.id())).isEqualTo(row);
                                return sent() - start - (start - empty);
                            });
            System.out.printf(
                    "RECON_BYTES size=%d arm=%s sampledRows=%d bytes=%d%n",
                    size, batch ? "B" : "A", page.size(), bytes);
        }
    }

    private long sent() {
        return jdbc.queryForObject(
                "SHOW SESSION STATUS LIKE 'Bytes_sent'", (rs, row) -> rs.getLong(2));
    }

    // 一桶、直接领取、本地单流水。整批 SQL 生成，造数不计入扫描时间。
    static long seed(JdbcTemplate jdbc, long storeId, int size) {
        assertThat(size).isBetween(1, 100_000);
        String name = "recon-" + UUID.randomUUID();
        jdbc.update(
                """
                INSERT INTO campaigns(name,total_stock,status,start_at,end_at,redeem_end_at,fulfillment_mode,
                    created_by,store_id,redeemable_item,usage_rules,local_ledger_version)
                SELECT ?,?,'ACTIVE',UTC_TIMESTAMP(3)-INTERVAL 1 DAY,UTC_TIMESTAMP(3)+INTERVAL 1 DAY,
                    UTC_TIMESTAMP(3)+INTERVAL 2 DAY,'LOCAL',id,?,'饮品','到店兑换',2
                FROM users WHERE username='admin-demo'
                """,
                name,
                size,
                storeId);
        long campaign =
                jdbc.queryForObject("SELECT id FROM campaigns WHERE name=?", Long.class, name);
        jdbc.update(
                """
                INSERT INTO campaign_stock_buckets(campaign_id,bucket_no,capacity,available_stock,issued_stock)
                VALUES (?,0,?,0,?)
                """,
                campaign,
                size,
                size);
        String prefix = "recon-" + campaign + "-";
        assertThat(
                        jdbc.update(
                                """
                INSERT INTO users(username,password_hash,role)
                WITH RECURSIVE seq(n) AS (SELECT 0 UNION ALL SELECT n+1 FROM seq WHERE n<499)
                SELECT CONCAT(?,a.n*500+b.n),'unused','USER' FROM seq a CROSS JOIN seq b
                WHERE a.n*500+b.n < ?
                """,
                                prefix,
                                size))
                .isEqualTo(size);
        assertThat(
                        jdbc.update(
                                """
                INSERT INTO fulfillment_orders(request_no,campaign_id,user_id,fulfillment_mode,status,revision,
                    expires_at,completed_at)
                SELECT UUID(),?,id,'LOCAL','FULFILLED',1,UTC_TIMESTAMP(3)+INTERVAL 1 DAY,UTC_TIMESTAMP(3)
                FROM users WHERE username LIKE ? ORDER BY id
                """,
                                campaign,
                                prefix + "%"))
                .isEqualTo(size);
        jdbc.update(
                """
                INSERT INTO stock_ledger(order_id,campaign_id,entry_type,stock_bucket,delta_available,delta_reserved,delta_issued)
                SELECT id,campaign_id,'LOCAL_ISSUE',0,-1,0,1 FROM fulfillment_orders WHERE campaign_id=?
                """,
                campaign);
        jdbc.update(
                """
                INSERT INTO user_vouchers(order_id,campaign_id,user_id,status,store_id,redemption_code,expires_at)
                SELECT id,campaign_id,user_id,'UNUSED',?,LOWER(LPAD(HEX(id),32,'0')),expires_at
                FROM fulfillment_orders WHERE campaign_id=?
                """,
                storeId,
                campaign);
        jdbc.update(
                """
                INSERT INTO notifications(user_id,order_id,voucher_id,content)
                SELECT user_id,order_id,id,'发券成功' FROM user_vouchers WHERE campaign_id=?
                """,
                campaign);
        return campaign;
    }
}

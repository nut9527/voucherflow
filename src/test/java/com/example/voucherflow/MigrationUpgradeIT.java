package com.example.voucherflow;

import static org.assertj.core.api.Assertions.*;

import java.sql.DriverManager;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.testcontainers.mysql.MySQLContainer;

/** 从旧版表结构与业务数据升级，验证履约事实保留及新增字段的迁移结果。 */
class MigrationUpgradeIT {
    @Test
    void upgradeRetiresLegacyDeliveriesAndPreservesBusinessRecords() throws Exception {
        try (var mysql = new MySQLContainer("mysql:8.4").withDatabaseName("upgrade_test")) {
            mysql.start();
            Flyway.configure()
                    .dataSource(mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword())
                    .locations("classpath:db/migration")
                    .target("2")
                    .load()
                    .migrate();
            try (var connection =
                            DriverManager.getConnection(
                                    mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
                    var sql = connection.createStatement()) {
                sql.executeUpdate(
                        "INSERT INTO users(id,username,password_hash,role) VALUES(1,'upgrade-admin','unused','ADMIN'),(2,'upgrade-user','unused','USER')");
                sql.executeUpdate(
                        """
                    INSERT INTO campaigns(id,name,total_stock,available_stock,reserved_stock,issued_stock,status,
                      start_at,end_at,redeem_end_at,fulfillment_mode,created_by)
                    VALUES(1,'upgrade',2,1,0,1,'ACTIVE',UTC_TIMESTAMP(3),
                      TIMESTAMPADD(HOUR,1,UTC_TIMESTAMP(3)),TIMESTAMPADD(HOUR,2,UTC_TIMESTAMP(3)),'LOCAL',1)
                    """);
                sql.executeUpdate(
                        """
                    INSERT INTO fulfillment_orders(id,request_no,campaign_id,user_id,fulfillment_mode,status,expires_at,completed_at)
                    VALUES(1,UUID(),1,2,'LOCAL','FULFILLED',TIMESTAMPADD(HOUR,2,UTC_TIMESTAMP(3)),UTC_TIMESTAMP(3))
                    """);
                sql.executeUpdate(
                        """
                    INSERT INTO stock_ledger(order_id,campaign_id,entry_type,delta_available,delta_reserved,delta_issued)
                    VALUES(1,1,'RESERVE',-1,1,0),(1,1,'CONFIRM',0,-1,1)
                    """);
                sql.executeUpdate(
                        """
                    INSERT INTO user_vouchers(id,order_id,campaign_id,user_id,status,expires_at)
                    VALUES(1,1,1,2,'UNUSED',TIMESTAMPADD(HOUR,2,UTC_TIMESTAMP(3)))
                    """);
                sql.executeUpdate(
                        """
                    INSERT INTO outbox_events(id,event_type,aggregate_type,aggregate_id,payload)
                    VALUES(UUID(),'VoucherIssued.v1','USER_VOUCHER','1',JSON_OBJECT('data',JSON_OBJECT('orderId','1')))
                    """);
                Flyway.configure()
                        .dataSource(mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword())
                        .locations("classpath:db/migration")
                        .target("5")
                        .load()
                        .migrate();
                sql.executeUpdate(
                        "INSERT INTO reconciliation_runs(campaign_id,cutoff_at,state) VALUES(1,UTC_TIMESTAMP(3),'READY')");
                sql.executeUpdate(
                        """
                    INSERT INTO campaigns(id,name,total_stock,available_stock,reserved_stock,status,
                        start_at,end_at,redeem_end_at,fulfillment_mode,supplier_id,product_code,contract_version,created_by)
                    VALUES(2,'supplier',5,1,4,'ACTIVE',UTC_TIMESTAMP(3),UTC_TIMESTAMP(3)+INTERVAL 1 HOUR,
                        UTC_TIMESTAMP(3)+INTERVAL 2 HOUR,'SUPPLIER','simulator','course','v1',1)
                    """);
                sql.executeUpdate(
                        """
                    INSERT INTO fulfillment_orders(id,request_no,campaign_id,user_id,fulfillment_mode,
                        supplier_id,product_code,contract_version,request_fingerprint,idempotency_deadline_at,
                        expires_at,status,completed_at,job_state)
                    VALUES(2,UUID(),2,2,'SUPPLIER','simulator','course','v1',REPEAT('a',64),
                        UTC_TIMESTAMP(3)+INTERVAL 1 HOUR,UTC_TIMESTAMP(3)+INTERVAL 2 HOUR,'PENDING',NULL,'WAITING_EVENT'),
                          (3,UUID(),2,1,'SUPPLIER','simulator','course','v1',REPEAT('b',64),
                        UTC_TIMESTAMP(3)+INTERVAL 1 HOUR,UTC_TIMESTAMP(3)+INTERVAL 2 HOUR,'FAILED',UTC_TIMESTAMP(3),'DONE')
                    """);
                sql.executeUpdate(
                        """
                    INSERT INTO notifications(id,event_id,user_id,order_id,content)
                    VALUES(70,UUID(),1,3,'历史通知')
                    """);
                sql.executeUpdate(
                        """
                    INSERT INTO users(id,username,password_hash,role)
                    VALUES(3,'attempted','unused','USER'),(4,'observed','unused','USER'),(5,'counted','unused','USER'),
                          (6,'dead-letter','unused','USER')
                    """);
                sql.executeUpdate(
                        """
                    INSERT INTO fulfillment_orders(id,request_no,campaign_id,user_id,fulfillment_mode,
                        supplier_id,product_code,contract_version,request_fingerprint,idempotency_deadline_at,
                        expires_at,status,job_state,issue_attempts)
                    SELECT u.id+1,UUID(),o.campaign_id,u.id,o.fulfillment_mode,o.supplier_id,o.product_code,
                        o.contract_version,o.request_fingerprint,o.idempotency_deadline_at,o.expires_at,
                        'UNKNOWN','WAITING_EVENT',IF(u.id=5,1,0)
                    FROM users u JOIN fulfillment_orders o ON o.id=2 WHERE u.id BETWEEN 3 AND 5
                    """);
                sql.executeUpdate(
                        "INSERT INTO fulfillment_attempts(id,order_id,execution_token,action) VALUES(UUID(),4,UUID(),'ISSUE')");
                sql.executeUpdate(
                        """
                    INSERT INTO supplier_receipts(order_id,supplier_id,receipt_key,payload_hash,source,request_no,
                        product_code,subject_ref,status,result_version,apply_state)
                    SELECT id,supplier_id,UUID(),REPEAT('c',64),'CALLBACK',request_no,product_code,
                        'user:4','ACCEPTED',1,'PENDING' FROM fulfillment_orders WHERE id=5
                    """);
                sql.executeUpdate(
                        """
                    INSERT INTO fulfillment_orders(id,request_no,campaign_id,user_id,fulfillment_mode,
                        supplier_id,product_code,contract_version,request_fingerprint,idempotency_deadline_at,
                        expires_at,status,completed_at,job_state)
                    SELECT 7,UUID(),campaign_id,6,fulfillment_mode,supplier_id,product_code,contract_version,
                        request_fingerprint,idempotency_deadline_at,expires_at,'FAILED',UTC_TIMESTAMP(3),'DONE'
                    FROM fulfillment_orders WHERE id=3
                    """);
                sql.executeUpdate(
                        """
                    INSERT INTO stock_ledger(order_id,campaign_id,entry_type,delta_available,delta_reserved,delta_issued)
                    SELECT id,campaign_id,'RESERVE',-1,1,0 FROM fulfillment_orders WHERE campaign_id=2
                    """);
                sql.executeUpdate(
                        """
                    INSERT INTO stock_ledger(order_id,campaign_id,entry_type,delta_available,delta_reserved,delta_issued)
                    SELECT id,campaign_id,'RELEASE',1,-1,0 FROM fulfillment_orders WHERE id IN (3,7)
                    """);
                // 死信是 Broker 侧事实。其发布状态仍为 SENT，保留一份旧通知组死信正文，升级后按原订单核对。
                sql.execute(
                        """
                    SET @archived_dlq_body = JSON_OBJECT('eventId',UUID(),'eventType','FulfillmentFailed.v1',
                        'data',JSON_OBJECT('orderId','7'))
                    """);
                sql.executeUpdate(
                        """
                    INSERT INTO outbox_events(id,event_type,aggregate_type,aggregate_id,payload,state,
                                              attempt_count,lease_token,lease_until,sent_at)
                    VALUES (UUID(),'FulfillmentRequested.v1','FULFILLMENT_ORDER','2',
                            JSON_OBJECT('data',JSON_OBJECT('orderId','2')),'SENDING',1,UUID(),UTC_TIMESTAMP(3),NULL),
                           (UUID(),'FulfillmentRequested.v1','FULFILLMENT_ORDER','4',
                            JSON_OBJECT('data',JSON_OBJECT('orderId','4')),'SENT',1,NULL,NULL,UTC_TIMESTAMP(3)),
                           (JSON_UNQUOTE(JSON_EXTRACT(@archived_dlq_body,'$.eventId')),'FulfillmentFailed.v1',
                            'FULFILLMENT_ORDER','7',@archived_dlq_body,'SENT',1,NULL,NULL,UTC_TIMESTAMP(3))
                    """);
                Flyway.configure()
                        .dataSource(mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword())
                        .locations("classpath:db/migration")
                        .load()
                        .migrate();
                try (var rows =
                        sql.executeQuery(
                                """
                    SELECT o.status,o.job_state,c.available_stock,c.reserved_stock,c.issued_stock,
                      (SELECT COUNT(*) FROM stock_ledger WHERE campaign_id=1) AS ledger_count,
                      (SELECT COUNT(*) FROM user_vouchers) AS voucher_count,
                      (SELECT upper_order_id FROM reconciliation_runs WHERE campaign_id=1) AS scan_boundary,
                      (SELECT local_ledger_version FROM campaigns WHERE id=1) AS ledger_version
                    FROM fulfillment_orders o JOIN campaign_stock_totals c ON c.campaign_id=o.campaign_id WHERE o.id=1
                    """)) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getString(1)).isEqualTo("FULFILLED");
                    assertThat(rows.getString(2)).isEqualTo("DONE");
                    assertThat(rows.getInt(3)).isEqualTo(1);
                    assertThat(rows.getInt(4)).isZero();
                    assertThat(rows.getInt(5)).isEqualTo(1);
                    assertThat(rows.getInt(6)).isEqualTo(2);
                    assertThat(rows.getInt(7)).isEqualTo(1);
                    assertThat(rows.getLong(8)).isEqualTo(1);
                    assertThat(rows.getInt(9)).isEqualTo(1);
                }
                try (var rows =
                        sql.executeQuery(
                                "SELECT order_id,voucher_id FROM notifications WHERE order_id=1")) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getLong(1)).isEqualTo(1);
                    assertThat(rows.getLong(2)).isEqualTo(1);
                    assertThat(rows.next()).isFalse();
                }
                try (var rows =
                        sql.executeQuery(
                                "SELECT content FROM notifications WHERE id=70 AND order_id=3")) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getString(1)).isEqualTo("历史通知");
                }
                try (var rows =
                        sql.executeQuery(
                                "SELECT job_state,next_action FROM fulfillment_orders WHERE id=2")) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getString(1)).isEqualTo("READY");
                    assertThat(rows.getString(2)).isEqualTo("ISSUE");
                }
                try (var rows =
                        sql.executeQuery(
                                """
                        SELECT COUNT(*) FROM fulfillment_orders WHERE id IN (4,5,6)
                        AND job_state='READY' AND next_action='QUERY'
                        """)) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getInt(1)).isEqualTo(3);
                }
                try (var rows =
                        sql.executeQuery(
                                "SELECT order_id FROM notifications WHERE order_id IN (2,4,5,6)")) {
                    assertThat(rows.next()).isFalse();
                }
                try (var rows =
                        sql.executeQuery(
                                """
                        SELECT o.status,o.job_state,n.user_id,n.voucher_id
                        FROM fulfillment_orders o JOIN notifications n ON n.order_id=o.id AND n.channel='IN_APP'
                        WHERE o.id=CAST(JSON_UNQUOTE(JSON_EXTRACT(@archived_dlq_body,'$.data.orderId')) AS UNSIGNED)
                        """)) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getString(1)).isEqualTo("FAILED");
                    assertThat(rows.getString(2)).isEqualTo("DONE");
                    assertThat(rows.getLong(3)).isEqualTo(6);
                    assertThat(rows.getObject(4)).isNull();
                    assertThat(rows.next()).isFalse();
                }
                try (var rows =
                        sql.executeQuery(
                                "SELECT DISTINCT claim_mode,claim_dispatch FROM campaigns")) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getString(1)).isEqualTo("DIRECT");
                    assertThat(rows.getString(2)).isEqualTo("BROKER");
                    assertThat(rows.next()).isFalse();
                }
                try (var rows =
                        sql.executeQuery(
                                """
                        SELECT table_name FROM information_schema.tables WHERE table_schema=DATABASE()
                        AND table_name IN ('outbox_events','consumed_events')
                        """)) {
                    assertThat(rows.next()).isFalse();
                }
                try (var rows =
                        sql.executeQuery("SELECT store_id,redemption_code FROM user_vouchers")) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getObject(1)).isNull();
                    assertThat(rows.getObject(2)).isNull();
                }
                // 滚动升级期间旧扫描者仍会插入不带 queued_at、started_at 的记录。
                sql.executeUpdate(
                        """
                        INSERT INTO reconciliation_runs(campaign_id,cutoff_at,upper_order_id)
                        VALUES(1,TIMESTAMPADD(SECOND,-1,UTC_TIMESTAMP(3)),1)
                        """);
                try (var rows =
                        sql.executeQuery(
                                """
                        SELECT accounting_valid,accounting_observed_at,queued_at,
                               claimable_at=cutoff_at AS eligible_since_cutoff
                        FROM reconciliation_runs
                        """)) {
                    for (int i = 0; i < 2; i++) {
                        assertThat(rows.next()).isTrue();
                        assertThat(rows.getObject(1)).isNull();
                        assertThat(rows.getObject(2)).isNull();
                        assertThat(rows.getObject(3)).isNull();
                        assertThat(rows.getBoolean("eligible_since_cutoff")).isTrue();
                    }
                    assertThat(rows.next()).isFalse();
                }
            }
        }
    }
}

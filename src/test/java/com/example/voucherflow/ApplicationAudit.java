package com.example.voucherflow;

import com.example.voucherflow.QueuedClaimLoadCheck.Sample;
import com.example.voucherflow.queue.ClaimCommand;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.springframework.jdbc.core.JdbcTemplate;

/** 库存充足的 SQL 混合场景。排空后做一次主库一致读，仅保存计划序号和核账结论。 */
final class ApplicationAudit {
    private ApplicationAudit() {}

    // 四表各自按活动和用户唯一。并集保留缺待办、缺决定或错归属的孤立记录。
    private static final String SQL =
            """
            WITH applicants AS (
                SELECT campaign_id,user_id FROM claim_inbox WHERE campaign_id=?
                UNION SELECT campaign_id,user_id FROM claim_results WHERE campaign_id=?
                UNION SELECT campaign_id,user_id FROM fulfillment_orders WHERE campaign_id=?
                UNION SELECT campaign_id,user_id FROM user_vouchers WHERE campaign_id=?
            )
            SELECT a.user_id,i.claim_id,i.status,r.claim_id,r.rejection,r.order_id,o.id,v.order_id,
                   o.status='FULFILLED' AND v.status='UNUSED' AND v.expires_at>UTC_TIMESTAMP(3)
                     AND v.store_id=c.store_id AND v.redemption_code IS NOT NULL
            FROM applicants a JOIN campaigns c ON c.id=a.campaign_id
            LEFT JOIN claim_inbox i ON i.campaign_id=a.campaign_id AND i.user_id=a.user_id
            LEFT JOIN claim_results r ON r.campaign_id=a.campaign_id AND r.user_id=a.user_id
            LEFT JOIN fulfillment_orders o ON o.campaign_id=a.campaign_id AND o.user_id=a.user_id
            LEFT JOIN user_vouchers v ON v.campaign_id=a.campaign_id AND v.user_id=a.user_id
            """;

    record Facts(
            String inboxId,
            String state,
            String decisionId,
            String rejection,
            Long decisionOrder,
            Long order,
            Long voucherOrder,
            boolean usable) {}

    record Detail(
            int sequence,
            int httpStatus,
            String outcome,
            boolean receipt,
            boolean inbox,
            boolean decision,
            boolean order,
            boolean voucher,
            boolean matchedClaim,
            boolean matchedIssue) {}

    record Report(
            int planned,
            int distinctUsers,
            Map<String, Integer> counts,
            Map<Integer, Integer> statusCounts,
            int orphanUsers,
            int integrityAlerts,
            List<Detail> details) {}

    static Report report(JdbcTemplate jdbc, long campaign, List<Sample> samples) {
        var facts = new HashMap<Long, Facts>();
        jdbc.query(
                SQL,
                rs -> {
                    facts.put(
                            rs.getLong(1),
                            new Facts(
                                    rs.getString(2),
                                    rs.getString(3),
                                    rs.getString(4),
                                    rs.getString(5),
                                    rs.getObject(6, Long.class),
                                    rs.getObject(7, Long.class),
                                    rs.getObject(8, Long.class),
                                    rs.getBoolean(9)));
                },
                campaign,
                campaign,
                campaign,
                campaign);
        return summarize(campaign, samples, facts);
    }

    static Report summarize(long campaign, List<Sample> samples, Map<Long, Facts> facts) {
        var users = new HashSet<Long>();
        var counts = new TreeMap<String, Integer>();
        var statuses = new TreeMap<Integer, Integer>();
        var details = new ArrayList<Detail>();
        int alerts = 0;
        for (var s : samples) {
            var row = facts.get(s.user());
            String expected = ClaimCommand.idFor(campaign, s.user()).toString();
            boolean receipt = s.valid() && s.status() == 202;
            boolean claim =
                    row != null
                            && expected.equals(row.inboxId())
                            && expected.equals(row.decisionId());
            boolean issued =
                    claim
                            && "DONE".equals(row.state())
                            && row.rejection() == null
                            && row.usable()
                            && row.order() != null
                            && row.order().equals(row.decisionOrder())
                            && row.order().equals(row.voucherOrder());
            boolean notSent = "NOT_SENT".equals(s.code());
            String outcome;
            if (!users.add(s.user())) outcome = "DUPLICATE_PLAN";
            else if (receipt && !expected.equals(s.claimId())) outcome = "RECEIPT_MISMATCH";
            else if (row == null)
                outcome =
                        receipt
                                ? "RECEIPT_MISSING_DB"
                                : notSent
                                        ? "NOT_SENT"
                                        : s.status() == 429
                                                ? "LIMITED_NO_ROW"
                                                : "UNCONFIRMED_NO_ROW";
            else if (notSent || s.status() == 429) outcome = "UNEXPECTED_DB_ROW";
            else if ("PENDING".equals(row.state())
                    && expected.equals(row.inboxId())
                    && row.decisionId() == null
                    && row.order() == null
                    && row.voucherOrder() == null) outcome = "PENDING";
            else if (claim
                    && "DONE".equals(row.state())
                    && row.rejection() != null
                    && row.order() == null
                    && row.voucherOrder() == null) outcome = "DB_REJECTED";
            else if (!issued) outcome = "INCONSISTENT_DB";
            else outcome = receipt ? "ISSUED" : "ISSUED_WITHOUT_RECEIPT";
            counts.merge(outcome, 1, Integer::sum);
            statuses.merge(s.status(), 1, Integer::sum);
            if ("ISSUED".equals(outcome)) continue;
            if (!"UNCONFIRMED_NO_ROW".equals(outcome)
                    && !"LIMITED_NO_ROW".equals(outcome)
                    && !"NOT_SENT".equals(outcome)) alerts++;
            details.add(
                    new Detail(
                            s.event().index() + 1,
                            s.status(),
                            outcome,
                            receipt,
                            row != null && row.inboxId() != null,
                            row != null && row.decisionId() != null,
                            row != null && row.order() != null,
                            row != null && row.voucherOrder() != null,
                            claim,
                            issued));
        }
        int orphans = (int) facts.keySet().stream().filter(id -> !users.contains(id)).count();
        return new Report(
                samples.size(), users.size(), counts, statuses, orphans, alerts + orphans, details);
    }
}

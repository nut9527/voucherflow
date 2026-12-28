package com.example.voucherflow.campaign;

import com.example.voucherflow.campaign.model.CampaignRow;
import com.example.voucherflow.campaign.model.CampaignStatus;
import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.campaign.model.ClaimMode;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

/** 发布时检查部署声明。服务分进程时由发布端声明完整通道，不在活动事务内探测远端。 */
@Component
public final class CampaignPublicationRoutes {
    private static final String MESSAGING = "voucherflow.messaging.";
    private final boolean allowUnitPool;
    private final boolean counter;
    private final boolean unitPool;
    private final boolean inbox;

    CampaignPublicationRoutes(Environment config) {
        allowUnitPool =
                config.getProperty(
                        "voucherflow.inventory.unit-pool-publication-enabled",
                        Boolean.class,
                        config.getProperty(
                                "VF_CLAIM_UNIT_POOL_PUBLICATION_ENABLED", Boolean.class, false));

        // 未声明跨进程能力时，只有同一进程同时配置了生产和对应的消费角色才允许发布。
        boolean broker =
                config.getProperty(MESSAGING + "enabled", Boolean.class, false)
                        && config.getProperty(MESSAGING + "producer-enabled", Boolean.class, true)
                        && config.getProperty(MESSAGING + "consumer-enabled", Boolean.class, true);
        String worker = config.getProperty(MESSAGING + "worker-engine", "COUNTER");
        counter =
                config.getProperty(
                        MESSAGING + "counter-route-enabled",
                        Boolean.class,
                        broker && "COUNTER".equalsIgnoreCase(worker));
        unitPool =
                config.getProperty(
                        MESSAGING + "unit-pool-route-enabled",
                        Boolean.class,
                        broker
                                && "UNIT_POOL".equalsIgnoreCase(worker)
                                && config.getProperty(
                                        MESSAGING + "unit-pool-producer-enabled",
                                        Boolean.class,
                                        false));
        inbox =
                config.getProperty(
                        MESSAGING + "inbox-route-enabled",
                        Boolean.class,
                        config.getProperty(
                                        MESSAGING + "inbox-producer-enabled", Boolean.class, false)
                                && config.getProperty(
                                        MESSAGING + "inbox-worker-enabled", Boolean.class, false));
    }

    String issue(CampaignRow row) {
        if (row.getClaimMode() != ClaimMode.QUEUED) return null;
        boolean usesUnits = row.getClaimEngineVersion() == CampaignRow.UNIT_POOL_ENGINE;
        if (usesUnits && row.getStatus() == CampaignStatus.DRAFT && !allowUnitPool) {
            return "库存单元引擎暂停发布新活动";
        }
        if (row.getClaimDispatch() == ClaimDispatch.SQL_INBOX) {
            return inbox ? null : "未配置 SQL_INBOX 通道，请核对持久受理、消费与查询服务";
        }
        if (usesUnits) {
            return unitPool ? null : "未配置 BROKER 库存单元通道，请核对专用生产者、主题和消费者";
        }
        return counter ? null : "未配置 BROKER 计数桶通道，请核对生产者、主题和消费者";
    }
}

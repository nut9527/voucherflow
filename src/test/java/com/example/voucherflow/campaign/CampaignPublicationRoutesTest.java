package com.example.voucherflow.campaign;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.voucherflow.campaign.model.CampaignRow;
import com.example.voucherflow.campaign.model.CampaignStatus;
import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.campaign.model.ClaimMode;
import com.example.voucherflow.campaign.model.FulfillmentMode;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;

class CampaignPublicationRoutesTest {
    private static final String MQ = "voucherflow.messaging.";
    private final MockEnvironment config =
            new MockEnvironment()
                    .withProperty("voucherflow.inventory.unit-pool-publication-enabled", "true");

    @Test
    void counterRequiresBrokerForQueuedLocalAndSupplierButNotDirect() {
        var draft = queued(1, ClaimDispatch.BROKER);
        var noBroker = new CampaignPublicationRoutes(config);
        assertThat(noBroker.issue(draft)).contains("BROKER");
        draft.setFulfillmentMode(FulfillmentMode.SUPPLIER);
        assertThat(noBroker.issue(draft)).contains("BROKER");
        draft.setClaimMode(ClaimMode.DIRECT);
        assertThat(noBroker.issue(draft)).isNull();

        draft.setClaimMode(ClaimMode.QUEUED);
        config.setProperty(MQ + "enabled", "true");
        assertThat(new CampaignPublicationRoutes(config).issue(draft)).isNull();
        config.setProperty(MQ + "producer-enabled", "false");
        assertThat(new CampaignPublicationRoutes(config).issue(draft)).contains("BROKER");
        config.setProperty(MQ + "counter-route-enabled", "true");
        assertThat(new CampaignPublicationRoutes(config).issue(draft)).isNull();
    }

    @Test
    void unitPoolBrokerNeedsItsOwnProducerAndConsumerOrAnExplicitDeployment() {
        var draft = queued(2, ClaimDispatch.BROKER);
        config.setProperty(MQ + "enabled", "true");
        config.setProperty(MQ + "inbox-route-enabled", "true");
        assertThat(new CampaignPublicationRoutes(config).issue(draft)).contains("BROKER");
        config.setProperty(MQ + "unit-pool-producer-enabled", "true");
        assertThat(new CampaignPublicationRoutes(config).issue(draft)).contains("BROKER");
        config.setProperty(MQ + "worker-engine", "UNIT_POOL");
        var combined = new CampaignPublicationRoutes(config);
        assertThat(combined.issue(draft)).isNull();
        assertThat(combined.issue(queued(1, ClaimDispatch.BROKER))).contains("BROKER");
        config.setProperty(MQ + "consumer-enabled", "false");
        assertThat(new CampaignPublicationRoutes(config).issue(draft)).contains("BROKER");
        config.setProperty(MQ + "unit-pool-route-enabled", "true");
        assertThat(new CampaignPublicationRoutes(config).issue(draft)).isNull();
    }

    @Test
    void sqlNeedsBothRolesAndExplicitDisableTakesPrecedence() {
        var draft = queued(2, ClaimDispatch.SQL_INBOX);
        config.setProperty(MQ + "unit-pool-route-enabled", "true");
        config.setProperty(MQ + "inbox-producer-enabled", "true");
        assertThat(new CampaignPublicationRoutes(config).issue(draft)).contains("SQL_INBOX");
        config.setProperty(MQ + "inbox-worker-enabled", "true");
        assertThat(new CampaignPublicationRoutes(config).issue(draft)).isNull();
        config.setProperty(MQ + "inbox-route-enabled", "false");
        assertThat(new CampaignPublicationRoutes(config).issue(draft)).contains("SQL_INBOX");
    }

    @Test
    void publicationPauseDoesNotChangeExistingRoutes() {
        config.setProperty("voucherflow.inventory.unit-pool-publication-enabled", "false");
        config.setProperty(MQ + "unit-pool-route-enabled", "true");
        config.setProperty(MQ + "inbox-route-enabled", "true");
        var routes = new CampaignPublicationRoutes(config);
        for (var dispatch : ClaimDispatch.values()) {
            var row = queued(2, dispatch);
            assertThat(routes.issue(row)).contains("暂停发布");
            row.setStatus(CampaignStatus.ACTIVE);
            assertThat(routes.issue(row)).isNull();
        }
    }

    private static CampaignRow queued(int version, ClaimDispatch dispatch) {
        var row = new CampaignRow();
        row.setStatus(CampaignStatus.DRAFT);
        row.setFulfillmentMode(FulfillmentMode.LOCAL);
        row.setClaimMode(ClaimMode.QUEUED);
        row.setClaimEngineVersion(version);
        row.setClaimDispatch(dispatch);
        return row;
    }
}

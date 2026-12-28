package com.example.voucherflow.inventory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.example.voucherflow.campaign.mapper.CampaignMapper;
import com.example.voucherflow.campaign.model.CampaignRow;
import com.example.voucherflow.campaign.model.CampaignStatus;
import com.example.voucherflow.inventory.mapper.StockUnitMapper;
import com.example.voucherflow.inventory.mapper.StockUnitMapper.Bucket;
import com.example.voucherflow.inventory.mapper.StockUnitMapper.Quota;
import com.example.voucherflow.queue.ClaimQueueProperties;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

class StockUnitRefillTest {
    @Test
    void groupsLowWaterBucketsButRechecksLocksAndActualStock() {
        var manager = mock(PlatformTransactionManager.class);
        when(manager.getTransaction(any())).thenAnswer(call -> new SimpleTransactionStatus());
        var metrics = new SimpleMeterRegistry();
        var units = mock(StockUnitMapper.class);
        var campaigns = mock(CampaignMapper.class);
        var pool =
                new StockUnitPool(
                        units,
                        campaigns,
                        new TransactionTemplate(manager),
                        mock(ClaimQueueProperties.class),
                        Clock.systemUTC(),
                        metrics,
                        "UNIT_POOL",
                        true,
                        true,
                        4,
                        8);

        var active = new CampaignRow();
        active.setStatus(CampaignStatus.ACTIVE);
        active.setClaimEngineVersion(CampaignRow.UNIT_POOL_ENGINE);
        active.setEndAt(Instant.MAX);
        when(campaigns.shareById(1)).thenReturn(Optional.of(active));
        var locked = new Bucket(1, 0);
        var ready = new Bucket(1, 1);
        var low = new Bucket(1, 2);
        var disappeared = new Bucket(2, 0);
        when(units.refillCandidates(4, 64, false, true))
                .thenReturn(List.of(locked, ready, low, disappeared));
        when(units.lockQuota(locked)).thenReturn(Optional.empty());
        when(units.lockQuota(ready)).thenReturn(Optional.of(new Quota(9, 6)));
        when(units.availableUnits(ready)).thenReturn(4);
        when(units.lockQuota(low)).thenReturn(Optional.of(new Quota(5, 12)));
        when(units.availableUnits(low)).thenReturn(1);
        when(units.advanceQuota(low, 5)).thenReturn(1);
        when(units.insertBatch(eq(low), anyString(), eq(12), eq(5))).thenReturn(1);
        when(units.insertUnits(low, 12, 5)).thenReturn(5);

        pool.refillLowBuckets();
        verify(manager, times(2)).commit(any());
        verify(campaigns).shareById(1);
        verify(units, never()).availableUnits(locked);
        verify(units, never()).advanceQuota(eq(ready), anyInt());
        verify(units, never()).lockQuota(disappeared);
        verify(units).insertUnits(low, 12, 5);
        assertThat(metrics.get("vf.stock.unit.replenished").counter().count()).isEqualTo(5);
    }
}

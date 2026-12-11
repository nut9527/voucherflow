package com.example.voucherflow.campaign.model;

import java.time.Instant;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableField;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;

/** 活动持久化模型，保存活动规则以及可用、预留、已发放库存。 */
@TableName("campaigns")
public class CampaignRow {
    public static final int COUNTED_ENGINE = 1;
    public static final int UNIT_POOL_ENGINE = 2;

    @TableId(type = IdType.AUTO)
    private Long id;

    private String name;
    private String description;
    private Long storeId;
    private String redeemableItem;
    private String usageRules;

    // 库存守恒：总库存 = 可用库存 + 预留库存 + 已发放库存。
    private int totalStock;
    private int stockBucketCount;
    private int localLedgerVersion = 1;
    private int claimEngineVersion = COUNTED_ENGINE;
    private ClaimDispatch claimDispatch = ClaimDispatch.BROKER;

    public int getClaimEngineVersion() {
        return claimEngineVersion;
    }

    public void setClaimEngineVersion(int claimEngineVersion) {
        this.claimEngineVersion = claimEngineVersion;
    }

    public ClaimDispatch getClaimDispatch() {
        return claimDispatch;
    }

    public void setClaimDispatch(ClaimDispatch claimDispatch) {
        this.claimDispatch = claimDispatch;
    }

    public int getLocalLedgerVersion() {
        return localLedgerVersion;
    }

    public void setLocalLedgerVersion(int localLedgerVersion) {
        this.localLedgerVersion = localLedgerVersion;
    }

    public int getStockBucketCount() {
        return stockBucketCount;
    }

    public void setStockBucketCount(int stockBucketCount) {
        this.stockBucketCount = stockBucketCount;
    }

    @TableField(exist = false)
    private int availableStock;

    @TableField(exist = false)
    private int reservedStock;

    @TableField(exist = false)
    private int issuedStock;

    private CampaignStatus status;
    private Instant startAt;
    private Instant endAt;
    private Instant redeemEndAt;
    private ClaimMode claimMode = ClaimMode.DIRECT;

    public ClaimMode getClaimMode() {
        return claimMode;
    }

    public void setClaimMode(ClaimMode claimMode) {
        this.claimMode = claimMode;
    }

    private FulfillmentMode fulfillmentMode;
    private String supplierId;
    private String productCode;
    private String contractVersion;
    private long createdBy;
    private Instant createdAt;
    private Instant updatedAt;

    public Long getStoreId() {
        return storeId;
    }

    public void setStoreId(Long storeId) {
        this.storeId = storeId;
    }

    public String getRedeemableItem() {
        return redeemableItem;
    }

    public void setRedeemableItem(String redeemableItem) {
        this.redeemableItem = redeemableItem;
    }

    public String getUsageRules() {
        return usageRules;
    }

    public void setUsageRules(String usageRules) {
        this.usageRules = usageRules;
    }

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public String getDescription() {
        return description;
    }

    public void setDescription(String description) {
        this.description = description;
    }

    public int getTotalStock() {
        return totalStock;
    }

    public void setTotalStock(int totalStock) {
        this.totalStock = totalStock;
    }

    public int getAvailableStock() {
        return availableStock;
    }

    public void setAvailableStock(int availableStock) {
        this.availableStock = availableStock;
    }

    public int getReservedStock() {
        return reservedStock;
    }

    public void setReservedStock(int reservedStock) {
        this.reservedStock = reservedStock;
    }

    public int getIssuedStock() {
        return issuedStock;
    }

    public void setIssuedStock(int issuedStock) {
        this.issuedStock = issuedStock;
    }

    public CampaignStatus getStatus() {
        return status;
    }

    public void setStatus(CampaignStatus status) {
        this.status = status;
    }

    public Instant getStartAt() {
        return startAt;
    }

    public void setStartAt(Instant startAt) {
        this.startAt = startAt;
    }

    public Instant getEndAt() {
        return endAt;
    }

    public void setEndAt(Instant endAt) {
        this.endAt = endAt;
    }

    public Instant getRedeemEndAt() {
        return redeemEndAt;
    }

    public void setRedeemEndAt(Instant redeemEndAt) {
        this.redeemEndAt = redeemEndAt;
    }

    public FulfillmentMode getFulfillmentMode() {
        return fulfillmentMode;
    }

    public void setFulfillmentMode(FulfillmentMode fulfillmentMode) {
        this.fulfillmentMode = fulfillmentMode;
    }

    public String getSupplierId() {
        return supplierId;
    }

    public void setSupplierId(String supplierId) {
        this.supplierId = supplierId;
    }

    public String getProductCode() {
        return productCode;
    }

    public void setProductCode(String productCode) {
        this.productCode = productCode;
    }

    public String getContractVersion() {
        return contractVersion;
    }

    public void setContractVersion(String contractVersion) {
        this.contractVersion = contractVersion;
    }

    public long getCreatedBy() {
        return createdBy;
    }

    public void setCreatedBy(long createdBy) {
        this.createdBy = createdBy;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public void setCreatedAt(Instant createdAt) {
        this.createdAt = createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }

    public void setUpdatedAt(Instant updatedAt) {
        this.updatedAt = updatedAt;
    }
}

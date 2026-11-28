package com.example.voucherflow.redemption.model;

import java.time.Instant;

/** 券持久化与查询模型，关联来源订单、所属用户和供应商券引用。 */
public class VoucherRow {
    private Long id;
    private long orderId;
    private long campaignId;
    private long userId;
    private String campaignName;
    private Long storeId;
    private String storeName;
    private String redemptionCode;
    private String redeemableItem;
    private String usageRules;

    private VoucherStatus status;
    private Instant issuedAt;
    private Instant expiresAt;
    private Instant usedAt;
    private String supplierVoucherRef;

    public Long getStoreId() {
        return storeId;
    }

    public void setStoreId(Long storeId) {
        this.storeId = storeId;
    }

    public String getStoreName() {
        return storeName;
    }

    public void setStoreName(String storeName) {
        this.storeName = storeName;
    }

    public String getRedemptionCode() {
        return redemptionCode;
    }

    public void setRedemptionCode(String redemptionCode) {
        this.redemptionCode = redemptionCode;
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

    public long getOrderId() {
        return orderId;
    }

    public void setOrderId(long orderId) {
        this.orderId = orderId;
    }

    public long getCampaignId() {
        return campaignId;
    }

    public void setCampaignId(long campaignId) {
        this.campaignId = campaignId;
    }

    public long getUserId() {
        return userId;
    }

    public void setUserId(long userId) {
        this.userId = userId;
    }

    public String getCampaignName() {
        return campaignName;
    }

    public void setCampaignName(String campaignName) {
        this.campaignName = campaignName;
    }

    public VoucherStatus getStatus() {
        return status;
    }

    public void setStatus(VoucherStatus status) {
        this.status = status;
    }

    public Instant getIssuedAt() {
        return issuedAt;
    }

    public void setIssuedAt(Instant issuedAt) {
        this.issuedAt = issuedAt;
    }

    public Instant getExpiresAt() {
        return expiresAt;
    }

    public void setExpiresAt(Instant expiresAt) {
        this.expiresAt = expiresAt;
    }

    public Instant getUsedAt() {
        return usedAt;
    }

    public void setUsedAt(Instant usedAt) {
        this.usedAt = usedAt;
    }

    public String getSupplierVoucherRef() {
        return supplierVoucherRef;
    }

    public void setSupplierVoucherRef(String supplierVoucherRef) {
        this.supplierVoucherRef = supplierVoucherRef;
    }
}

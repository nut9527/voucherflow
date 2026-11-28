package com.example.voucherflow.reconciliation;

/** 支持的修复动作：确认发放、释放预留和重新查单。 */
public enum RepairOperation {
    CONFIRM,
    RELEASE,
    REQUERY
}

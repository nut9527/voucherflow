package com.example.voucherflow.infrastructure;

import com.example.voucherflow.campaign.model.CampaignRow;
import java.util.Map;
import org.apache.ibatis.executor.Executor;
import org.apache.ibatis.mapping.MappedStatement;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Signature;
import org.apache.ibatis.session.ResultHandler;
import org.apache.ibatis.session.RowBounds;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionExecution;
import org.springframework.transaction.TransactionExecutionListener;

/** 压测专用。按同一次事务累计映射语句耗时，只在发券提交成功后输出一行。 */
@Component
@ConditionalOnProperty(name = "voucherflow.load.issue-stages", havingValue = "true")
@Intercepts({
    @Signature(
            type = Executor.class,
            method = "update",
            args = {MappedStatement.class, Object.class}),
    @Signature(
            type = Executor.class,
            method = "query",
            args = {MappedStatement.class, Object.class, RowBounds.class, ResultHandler.class})
})
final class IssueStageProbe implements Interceptor, TransactionExecutionListener {
    private static final Logger log = LoggerFactory.getLogger("vf.load.issueStages");
    private final ThreadLocal<Sample> current = new ThreadLocal<>();

    private static final class Sample {
        final Sample parent;
        final long epoch = System.currentTimeMillis();
        final long start = System.nanoTime();
        long stock, orders, bind, decisions, ledger, vouchers, notifications, release;
        long campaign, committing;
        int issued;

        Sample(Sample parent) {
            this.parent = parent;
        }
    }

    @Override
    public void afterBegin(TransactionExecution tx, Throwable failure) {
        if (failure == null) current.set(new Sample(current.get()));
    }

    private Sample endSample() {
        var sample = current.get();
        if (sample.parent == null) current.remove();
        else current.set(sample.parent);
        return sample;
    }

    @Override
    public Object intercept(Invocation call) throws Throwable {
        var s = current.get();
        if (s == null) return call.proceed();
        String id = ((MappedStatement) call.getArgs()[0]).getId();
        String method = id.substring(id.lastIndexOf('.', id.lastIndexOf('.') - 1) + 1);
        long start = System.nanoTime();
        Object result = call.proceed();
        long nanos = System.nanoTime() - start;
        switch (method) {
            case "StockUnitMapper.lockAvailable", "InventoryMapper.issueLocal" -> s.stock += nanos;
            case "LocalClaimBatchMapper.insertOrders",
                            "OrderMapper.insert",
                            "LocalIssueMapper.issuedOrders" ->
                    s.orders += nanos;
            case "StockUnitMapper.consume" -> s.bind += nanos;
            case "LocalClaimBatchMapper.insertClaims",
                            "LocalClaimBatchMapper.linkDecisions",
                            "LocalClaimBatchMapper.insertDecisions" ->
                    s.decisions += nanos;
            case "LocalIssueMapper.insertLedger", "LocalIssueMapper.writeLedger" ->
                    s.ledger += nanos;
            case "LocalIssueMapper.insertSingleVoucher",
                            "LocalIssueMapper.insertVouchers",
                            "LocalIssueMapper.writeVouchers",
                            "LocalIssueMapper.writeSingleVoucher",
                            "LocalIssueMapper.issuedVouchers" ->
                    s.vouchers += nanos;
            case "LocalIssueMapper.insertNotifications",
                    "LocalIssueMapper.writeNotifications",
                    "LocalIssueMapper.writeInboxNotifications" -> {
                s.notifications += nanos;
                s.campaign =
                        ((CampaignRow) ((Map<?, ?>) call.getArgs()[1]).get("campaign")).getId();
                s.issued = (int) result;
            }
            case "ClaimInboxWorkerMapper.finish",
                            "ClaimInboxWorkerMapper.release",
                            "ClaimInboxWorkerMapper.finishAndRelease" ->
                    s.release += nanos;
        }
        return result;
    }

    @Override
    public void beforeCommit(TransactionExecution tx) {
        current.get().committing = System.nanoTime();
    }

    @Override
    public void afterCommit(TransactionExecution tx, Throwable failure) {
        long end = System.nanoTime();
        var s = endSample();
        if (failure == null && s.issued > 0) {
            log.info(
                    "VF_ISSUE_US {} {} {} {} {} {} {} {} {} {} {} {} {}",
                    s.epoch,
                    s.campaign,
                    s.issued,
                    s.stock / 1000,
                    s.orders / 1000,
                    s.bind / 1000,
                    s.decisions / 1000,
                    s.ledger / 1000,
                    s.vouchers / 1000,
                    s.notifications / 1000,
                    s.release / 1000,
                    (end - s.committing) / 1000,
                    (end - s.start) / 1000);
        }
    }

    @Override
    public void afterRollback(TransactionExecution tx, Throwable failure) {
        endSample();
    }
}

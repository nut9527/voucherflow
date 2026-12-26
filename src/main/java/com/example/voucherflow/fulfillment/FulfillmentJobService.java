package com.example.voucherflow.fulfillment;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class FulfillmentJobService {
    private final SupplierStore store;
    private final FulfillmentJobStore jobs;
    private final FulfillmentProperties properties;

    public record Execution(
            SupplierStore.Order order,
            String attemptId,
            String token,
            String action,
            boolean manual,
            boolean retry) {}

    public FulfillmentJobService(
            SupplierStore store, FulfillmentJobStore jobs, FulfillmentProperties properties) {
        this.store = store;
        this.jobs = jobs;
        this.properties = properties;
    }

    /** 在订单锁内确定本次发放或查单，记录尝试并取得租约。执行器在事务提交后调用供应商。 */
    @Transactional
    public List<Execution> claim(int slots) {
        return claim(slots, slots);
    }

    @Transactional
    public List<Execution> claim(int slots, int retrySlots) {
        List<Execution> claimed = new ArrayList<>();
        boolean skippedRetry = claimDue(slots, retrySlots, claimed);
        if (skippedRetry && retrySlots > 0) {
            claimDue(slots - claimed.size(), 0, claimed);
        }
        return claimed;
    }

    private boolean claimDue(int slots, int retrySlots, List<Execution> claimed) {
        boolean skippedRetry = false;
        for (var order : jobs.lockDue(slots, retrySlots == 0)) {
            boolean manual = order.manualCredits() > 0;
            var now = store.now();
            boolean exhausted =
                    order.attemptCount() >= properties.getMaxAttempts()
                            || !now.isBefore(
                                    order.createdAt()
                                            .plusSeconds(properties.getMaxElapsedSeconds()));
            String action = manual ? "QUERY" : order.nextAction();
            if (exhausted && !manual) {
                if (!"ISSUE".equals(action)
                        || order.attemptCount() >= properties.getMaxAttempts()
                        || !jobs.canStartIssue(order.id(), false)) {
                    jobs.pause(order.id());
                    continue;
                }
            } else if ("ISSUE".equals(action) && !jobs.canStartIssue(order.id(), true)) {
                action = "QUERY";
            }
            boolean retry = order.attemptCount() > 0 || "QUERY".equals(action);
            if (retry && retrySlots == 0) {
                skippedRetry = true;
                continue;
            }
            if (retry) retrySlots--;
            String token = UUID.randomUUID().toString();
            String attemptId = UUID.randomUUID().toString();
            jobs.startAttempt(order.id(), attemptId, token, action, manual);
            claimed.add(
                    new Execution(store.find(order.id()), attemptId, token, action, manual, retry));
        }
        return skippedRetry;
    }

    @Transactional
    public void finish(Execution execution, String outcome) {
        jobs.finishAttempt(execution.attemptId(), outcome);
        var order = store.lock(execution.order().id());
        // 自动查单返回查无记录时，下次领取仍须重新判断发放资格。人工查单不授权重新发放。
        boolean canIssue =
                !execution.manual()
                        && "NOT_FOUND".equals(outcome)
                        && order.lastVersion() == null
                        && store.now().isBefore(order.deadline());
        int delaySeconds = 1 << Math.min(order.attemptCount(), 5);
        jobs.reschedule(order.id(), execution.token(), canIssue ? "ISSUE" : "QUERY", delaySeconds);
    }

    @Transactional
    public void recoverExpired() {
        jobs.recoverExpired();
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void requeryInCurrentTransaction(long orderId) {
        if (!jobs.grantQuery(orderId)) {
            throw new BusinessException(ErrorCode.REPAIR_NOT_ALLOWED);
        }
    }
}

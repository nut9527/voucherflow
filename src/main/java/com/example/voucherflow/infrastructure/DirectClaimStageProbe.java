package com.example.voucherflow.infrastructure;

import org.apache.ibatis.executor.Executor;
import org.apache.ibatis.mapping.MappedStatement;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Signature;
import org.apache.ibatis.session.ResultHandler;
import org.apache.ibatis.session.RowBounds;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionExecution;
import org.springframework.transaction.TransactionExecutionListener;

/** 与门店许可计时共用请求上下文。映射语句含锁等待，提交与归还连接单独计时。 */
@Component
@ConditionalOnProperty(name = "logging.level.vf.load.directClaim", havingValue = "DEBUG")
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
final class DirectClaimStageProbe implements Interceptor, TransactionExecutionListener {
    @Override
    public Object intercept(Invocation call) throws Throwable {
        var timing = DirectClaimTiming.current();
        if (timing == null) return call.proceed();
        var statement = (MappedStatement) call.getArgs()[0];
        long start = System.nanoTime();
        try {
            return call.proceed();
        } finally {
            timing.statement(statement.getId(), System.nanoTime() - start);
        }
    }

    @Override
    public void beforeCommit(TransactionExecution tx) {
        var timing = DirectClaimTiming.current();
        if (timing != null) timing.beforeCommit(System.nanoTime());
    }

    @Override
    public void afterCommit(TransactionExecution tx, Throwable failure) {
        var timing = DirectClaimTiming.current();
        if (timing != null) timing.afterCommit(System.nanoTime());
    }
}

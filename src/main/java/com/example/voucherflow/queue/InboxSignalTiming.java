package com.example.voucherflow.queue;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** 压测时由同一个 Pending 携带。写线程在 complete 前赋值，请求线程只在 get 成功后读取。 */
final class InboxSignalTiming {
    private static final Logger log = LoggerFactory.getLogger("vf.load.inboxBatch");
    private long queueNanos = -1;
    private long transactionNanos = -1;
    private long commitAt, signalAt;
    private boolean retried;

    static InboxSignalTiming start() {
        return log.isDebugEnabled() ? new InboxSignalTiming() : null;
    }

    void dequeued(long waited) {
        // 重试使用同一条待办，不把首轮回滚和再次查库时间并入排队。
        if (queueNanos < 0) queueNanos = waited;
    }

    void signaling(long transaction, boolean retry, long commitAt, long now) {
        transactionNanos = transaction;
        retried = retry;
        this.commitAt = commitAt;
        signalAt = now;
    }

    void returned(long entered, long end) {
        if (transactionNanos < 0 || queueNanos < 0 || end - signalAt < 0 || end - entered < 0) {
            ignored("UNPAIRED", end);
        } else if (signalAt - entered <= 0) {
            ignored("READY", end);
        } else {
            long logStart = System.nanoTime();
            log.debug(
                    "VF_INBOX_SIGNAL {} {} {} {} {}",
                    retried ? "RETRIED" : "MATCHED",
                    signalAt,
                    queueNanos,
                    transactionNanos,
                    end - signalAt);
            if (commitAt != 0)
                ClaimIngressTiming.resumed(commitAt, signalAt, end, logStart, System.nanoTime());
        }
    }

    void ignored(String category, long now) {
        log.debug("VF_INBOX_SIGNAL {} {} 0 0 0", category, now);
    }
}

package com.example.voucherflow.queue;

import jakarta.servlet.ServletOutputStream;
import jakarta.servlet.WriteListener;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.servlet.http.HttpServletResponseWrapper;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.StringJoiner;

/** 入口诊断专用。只转发同步 JSON 响应，不缓存正文，也不提前刷新。 */
final class ReceiptTiming extends HttpServletResponseWrapper {
    private enum Failure {
        SESSION_BEFORE_FLUSH,
        SESSION_AFTER_FLUSH,
        WRITE,
        FLUSH,
        CHAIN,
        STATUS,
        NO_WRITE
    }

    private Failure failure;
    private ServletOutputStream stream;
    private boolean started;
    private long start, lastEnd, ticketSign = -1, responseBuild = -1;
    private long beforeWrite, write, flush, betweenWrites, sessionBeforeFlush, sessionAfterFlush;
    private long savesSinceLastIo;
    private int writeCalls, flushCalls, sessionSaves;
    private static final int OPERATIONS = ClaimIngressTiming.SessionOperation.values().length;
    private static final int PHASE_SIZE = 1 + 2 * OPERATIONS;
    private long[] sessionOperations;
    private String failureBeforeFlush = "", failureAfterFlush = "";
    private long renewStart, renewEnd, committed, notified, resumed, flushStart, flushEnd;
    private long signalLogStart, signalLogEnd;
    private long hashStart, hashSent, hashCallback, hashEnd;
    private boolean hashTimeout;

    ReceiptTiming(HttpServletResponse response) {
        super(response);
    }

    void begin() {
        started = true;
        start = System.nanoTime();
    }

    void renewal(long start, long end) {
        renewStart = start;
        renewEnd = end;
    }

    void resumed(long committed, long notified, long resumed, long logStart, long logEnd) {
        this.committed = committed;
        this.notified = notified;
        this.resumed = resumed;
        signalLogStart = logStart;
        signalLogEnd = logEnd;
    }

    void hashWrite(long start, long sent, long callback, long end, boolean timeout) {
        if (hashStart != 0 || failure != null) return;
        hashStart = start;
        hashSent = sent;
        hashCallback = callback;
        hashEnd = end;
        hashTimeout = timeout;
    }

    // 全部时刻来自同一 JVM 的单调时钟。0 表示未观察到，错误响应的刷新不计入回执。
    String timeline() {
        if (renewStart == 0 && committed == 0 && hashStart == 0) return "";
        String signal =
                signalLogStart == 0
                        ? ""
                        : "VF_SIGNAL_NS " + signalLogStart + " " + signalLogEnd + " " + start + " ";
        return signal
                + "VF_INBOX_HTTP "
                + renewStart
                + " "
                + renewEnd
                + " "
                + committed
                + " "
                + notified
                + " "
                + resumed
                + " "
                + hashStart
                + " "
                + hashSent
                + " "
                + hashCallback
                + " "
                + hashEnd
                + " "
                + (hashTimeout ? 1 : 0)
                + " "
                + flushStart
                + " "
                + flushEnd
                + " ";
    }

    boolean started() {
        return started;
    }

    void signed(long nanos) {
        ticketSign = nanos;
    }

    void built() {
        lastEnd = System.nanoTime();
        responseBuild = lastEnd - start - ticketSign - savesSinceLastIo;
        savesSinceLastIo = 0;
    }

    // 保存次数、各命令累计耗时、各命令调用次数，按首次刷新前后分成两组。
    void sessionOperation(ClaimIngressTiming.SessionOperation operation, long nanos) {
        if (sessionOperations == null) sessionOperations = new long[2 * PHASE_SIZE];
        int index = (flushCalls == 0 ? 0 : PHASE_SIZE) + 1 + operation.ordinal();
        sessionOperations[index] += nanos;
        sessionOperations[index + OPERATIONS]++;
    }

    void sessionSaved(long nanos) {
        // SessionRepository.save 可能发生在首次提交响应前，也可能在过滤器 finally 中再次执行。
        if (flushCalls == 0) sessionBeforeFlush += nanos;
        else sessionAfterFlush += nanos;
        savesSinceLastIo += nanos;
        sessionSaves++;
        // 前置续期后 save 仍被调用，但没有 Redis 命令。保留真实的零次计数。
        if (renewStart != 0 && sessionOperations == null)
            sessionOperations = new long[2 * PHASE_SIZE];
        if (sessionOperations != null) sessionOperations[flushCalls == 0 ? 0 : PHASE_SIZE]++;
    }

    void sessionSaveFailed(
            ClaimIngressTiming.SessionOperation operation,
            ClaimIngressTiming.SessionFailure cause,
            long operationNanos,
            long saveNanos) {
        // 同阶段多次失败只记首笔。后续保存异常不能覆盖最初的写出或刷新失败。
        boolean before = flushCalls == 0;
        if (!(before ? failureBeforeFlush : failureAfterFlush).isEmpty()) return;
        var stage = before ? Failure.SESSION_BEFORE_FLUSH : Failure.SESSION_AFTER_FLUSH;
        failed(stage);
        String detail =
                "VF_SESSION_FAILURE "
                        + stage
                        + " "
                        + (operation == null ? "UNKNOWN" : operation)
                        + " "
                        + cause
                        + " "
                        + operationNanos
                        + " "
                        + saveNanos
                        + " ";
        if (before) failureBeforeFlush = detail;
        else failureAfterFlush = detail;
    }

    // 保留首次失败阶段，防止错误响应或退出时再次保存会话覆盖原始故障。
    private void failed(Failure stage) {
        if (failure == null) failure = stage;
    }

    @FunctionalInterface
    private interface IoCall {
        void run() throws IOException;
    }

    private void measure(boolean flushing, IoCall call) throws IOException {
        if (responseBuild < 0) {
            call.run();
            return;
        }
        long from = System.nanoTime();
        boolean firstFlush = flushing && flushStart == 0 && failure == null && getStatus() == 202;
        if (firstFlush) flushStart = from;
        try {
            call.run();
        } catch (IOException | RuntimeException ex) {
            failed(flushing ? Failure.FLUSH : Failure.WRITE);
            throw ex;
        }
        long to = System.nanoTime();
        if (firstFlush) flushEnd = to;
        long gap = from - lastEnd - savesSinceLastIo;
        if (writeCalls == 0 && flushCalls == 0) beforeWrite = gap;
        else betweenWrites += gap;
        savesSinceLastIo = 0;
        lastEnd = to;
        if (flushing) {
            flush += to - from;
            flushCalls++;
        } else {
            write += to - from;
            writeCalls++;
        }
    }

    @Override
    public void flushBuffer() throws IOException {
        measure(true, super::flushBuffer);
    }

    @Override
    public ServletOutputStream getOutputStream() throws IOException {
        if (stream != null) return stream;
        var delegate = super.getOutputStream();
        stream =
                new ServletOutputStream() {
                    @Override
                    public boolean isReady() {
                        return delegate.isReady();
                    }

                    @Override
                    public void setWriteListener(WriteListener listener) {
                        delegate.setWriteListener(listener);
                    }

                    @Override
                    public void write(int b) throws IOException {
                        measure(false, () -> delegate.write(b));
                    }

                    @Override
                    public void write(byte[] b, int off, int len) throws IOException {
                        measure(false, () -> delegate.write(b, off, len));
                    }

                    @Override
                    public void write(ByteBuffer b) throws IOException {
                        measure(false, () -> delegate.write(b));
                    }

                    @Override
                    public void flush() throws IOException {
                        measure(true, delegate::flush);
                    }

                    @Override
                    public void close() throws IOException {
                        measure(true, delegate::close);
                    }
                };
        return stream;
    }

    String prefix(long end, boolean completed, int status) {
        if (!started) return "";
        if (!completed) failed(Failure.CHAIN);
        else if (status != 202) failed(Failure.STATUS);
        else if (writeCalls == 0) failed(Failure.NO_WRITE);
        if (failure != null)
            return failureBeforeFlush + failureAfterFlush + "VF_RECEIPT_FAILURE " + failure + " ";
        if (ticketSign < 0 || responseBuild < 0) return "";
        long tail = end - lastEnd - savesSinceLastIo;
        String operations = "";
        if (sessionOperations != null) {
            var fields = new StringJoiner(" ", "VF_SESSION_NS ", " ");
            for (long value : sessionOperations) fields.add(Long.toString(value));
            operations = fields.toString();
        }
        return operations
                + "VF_RECEIPT_NS "
                + ticketSign
                + " "
                + responseBuild
                + " "
                + beforeWrite
                + " "
                + write
                + " "
                + flush
                + " "
                + betweenWrites
                + " "
                + tail
                + " "
                + sessionBeforeFlush
                + " "
                + sessionAfterFlush
                + " "
                + (end - start)
                + " "
                + writeCalls
                + " "
                + flushCalls
                + " "
                + sessionSaves
                + " ";
    }
}

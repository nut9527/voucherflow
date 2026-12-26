package com.example.voucherflow.infrastructure;

import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionExecution;
import org.springframework.transaction.TransactionExecutionListener;

/** Per-request timings. The inbox writer copies only durations, never the HTTP context. */
@Component
public final class HttpObservation implements TransactionExecutionListener {
    private static final ThreadLocal<Trace> active = new ThreadLocal<>();

    public static final class Trace {
        String channel;
        long session = -1, permit = -1, borrow = -1, commit = -1;
        long modeReady, admitted;
        private long commitStarted;

        public void session(long nanos) {
            session = add(session, nanos);
        }

        public void permit(long nanos) {
            permit = add(permit, nanos);
        }

        void borrowed(long nanos) {
            borrow = add(borrow, nanos);
        }

        private static long add(long previous, long elapsed) {
            return Math.max(0, previous) + elapsed;
        }
    }

    public static Trace current() {
        return active.get();
    }

    public static void admissionStarted() {
        var trace = current();
        if (trace != null) trace.modeReady = System.nanoTime();
    }

    public static void admissionDecided() {
        var trace = current();
        if (trace != null) trace.admitted = System.nanoTime();
    }

    static void enter(Trace trace) {
        active.set(trace);
    }

    static void leave() {
        active.remove();
    }

    /** Use the activity's stored routing decision once available, even for direct HTTP calls. */
    public static void claim(boolean queued, boolean sql) {
        Trace trace = current();
        if (trace != null) trace.channel = queued ? (sql ? "sql" : "broker") : "direct";
    }

    public static Batch batch() {
        return new Batch();
    }

    public static final class Batch implements AutoCloseable {
        private final Trace previous = current();
        private final Trace timings = new Trace();

        private Batch() {
            enter(timings);
        }

        /** Called before completion of each request's future, including retry attempts. */
        public void copyTo(Trace request) {
            if (request == null) return;
            if (timings.borrow >= 0) request.borrowed(timings.borrow);
            if (timings.commit >= 0) request.commit = Trace.add(request.commit, timings.commit);
        }

        @Override
        public void close() {
            if (previous == null) leave();
            else enter(previous);
        }
    }

    @Override
    public void beforeCommit(TransactionExecution tx) {
        Trace trace = current();
        if (trace != null) trace.commitStarted = System.nanoTime();
    }

    @Override
    public void afterCommit(TransactionExecution tx, Throwable failure) {
        Trace trace = current();
        if (trace != null && trace.commitStarted != 0) {
            trace.commit = Trace.add(trace.commit, System.nanoTime() - trace.commitStarted);
            trace.commitStarted = 0;
        }
    }
}

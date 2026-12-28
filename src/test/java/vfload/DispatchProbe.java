package vfload;

import jakarta.annotation.PreDestroy;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;

/** Test-only reference for platform wake-up and virtual thread dispatch in the hot API JVM. */
public final class DispatchProbe implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(DispatchProbe.class);
    static final long PERIOD = TimeUnit.MILLISECONDS.toNanos(50);
    private final Thread timer =
            Thread.ofPlatform().daemon().name("vf-load-dispatch").unstarted(this::sample);
    private final Executor dispatch;
    private final Consumer<String> output;
    private volatile boolean closed;
    private Tick pending;

    public DispatchProbe() {
        this(Thread::startVirtualThread, log::info);
    }

    DispatchProbe(Executor dispatch, Consumer<String> output) {
        this.dispatch = dispatch;
        this.output = output;
    }

    @EventListener(ApplicationReadyEvent.class)
    synchronized void start() {
        if (!closed && timer.getState() == Thread.State.NEW) timer.start();
    }

    private void sample() {
        long due = System.nanoTime() + PERIOD;
        while (!closed) {
            long wake = System.nanoTime();
            if (wake - due < 0) {
                LockSupport.parkNanos(due - wake);
                continue;
            }
            due = tick(due, wake);
        }
        if (pending != null) output.accept(pending.line());
    }

    // Only the platform thread touches pending or logs. A delayed task never queues another task
    // behind it.
    long tick(long due, long wake) {
        var tick = new Tick(System.currentTimeMillis(), wake, wake - due);
        var completed = pending != null && pending.delay >= 0 ? pending : null;
        if (completed != null) pending = null;
        if (pending == null) {
            tick.submitted = System.nanoTime();
            try {
                dispatch.execute(tick);
                pending = tick;
            } catch (RuntimeException unavailable) {
                // Report the missed observation without including any exception details.
            }
        }
        tick.cost = System.nanoTime() - wake;
        if (completed != null) output.accept(completed.line());
        if (pending != tick) output.accept(tick.line());
        // Retain the original cadence and skip elapsed slots.
        return due + (tick.late / PERIOD + 1) * PERIOD;
    }

    private static final class Tick implements Runnable {
        final long epochMs, wake, late;
        long submitted, cost;
        volatile long delay = -1;

        Tick(long epochMs, long wake, long late) {
            this.epochMs = epochMs;
            this.wake = wake;
            this.late = late;
        }

        @Override
        public void run() {
            delay = System.nanoTime() - submitted;
        }

        String line() {
            long observed = delay;
            long missed = late / PERIOD + (observed < 0 ? 1 : 0);
            return "VF_DISPATCH "
                    + epochMs
                    + " "
                    + wake
                    + " "
                    + late
                    + " "
                    + (observed < 0 ? 0 : submitted)
                    + " "
                    + observed
                    + " "
                    + cost
                    + " "
                    + missed;
        }
    }

    @Override
    @PreDestroy
    public synchronized void close() {
        closed = true;
        LockSupport.unpark(timer);
        try {
            timer.join();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}

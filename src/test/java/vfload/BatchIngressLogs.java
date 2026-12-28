package vfload;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.UnsynchronizedAppenderBase;
import java.util.ArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import org.slf4j.LoggerFactory;

/** Hot API probe only. Keep one original VF record per line, without the console layout. */
public final class BatchIngressLogs extends UnsynchronizedAppenderBase<ILoggingEvent>
        implements AutoCloseable {
    private static final int BATCH = 64;
    private static final String END = new String();
    private final LinkedBlockingQueue<String> queue;
    private final ReentrantReadWriteLock lifecycle = new ReentrantReadWriteLock();
    private final Logger parent, ingress, batch;
    private final boolean ingressAdditive, batchAdditive;
    private final Consumer<String> output;
    private final Thread writer;

    public BatchIngressLogs() {
        this((LoggerContext) LoggerFactory.getILoggerFactory(), System.out::println, 8192);
    }

    BatchIngressLogs(LoggerContext context, Consumer<String> output, int capacity) {
        setContext(context);
        setName("vf-batched-ingress");
        this.output = output;
        queue = new LinkedBlockingQueue<>(capacity);
        parent = context.getLogger("vf.load");
        ingress = context.getLogger("vf.load.claimIngress");
        batch = context.getLogger("vf.load.inboxBatch");
        ingressAdditive = ingress.isAdditive();
        batchAdditive = batch.isAdditive();
        writer = Thread.ofPlatform().daemon().name("vf-ingress-log").start(this::drain);
        start();
        ingress.setAdditive(false);
        batch.setAdditive(false);
        ingress.addAppender(this);
        batch.addAppender(this);
        enqueue("VF_INGRESS_LOG_BATCHED");
    }

    @Override
    protected void append(ILoggingEvent event) {
        String name = event.getLoggerName();
        if (event.getLevel() != Level.DEBUG
                || !(name.equals(ingress.getName()) || name.equals(batch.getName()))) {
            if (name.startsWith(ingress.getName()) ? ingressAdditive : batchAdditive)
                parent.callAppenders(event);
            return;
        }
        String line = event.getFormattedMessage();
        lifecycle.readLock().lock();
        try {
            if (isStarted()) enqueue(line);
            else output.accept(line);
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    // Apply backpressure on overflow. Even an interrupted producer must retain its evidence.
    private void enqueue(String line) {
        boolean interrupted = false;
        while (true) {
            try {
                queue.put(line);
                break;
            } catch (InterruptedException ex) {
                interrupted = true;
            }
        }
        if (interrupted) Thread.currentThread().interrupt();
    }

    private void drain() {
        var lines = new ArrayList<String>(BATCH);
        while (true) {
            try {
                lines.add(queue.take());
            } catch (InterruptedException ex) {
                continue;
            }
            if (lines.getFirst() == END) return;
            if (queue.size() < BATCH - 1) LockSupport.parkNanos(1_000_000L);
            queue.drainTo(lines, BATCH - 1);
            boolean done = lines.getLast() == END;
            if (done) lines.removeLast();
            output.accept(String.join("\n", lines));
            if (done) return;
            lines.clear();
        }
    }

    @Override
    public void close() throws InterruptedException {
        lifecycle.writeLock().lock();
        try {
            ingress.detachAppender(this);
            batch.detachAppender(this);
            ingress.setAdditive(ingressAdditive);
            batch.setAdditive(batchAdditive);
            stop();
            enqueue(END);
        } finally {
            lifecycle.writeLock().unlock();
        }
        writer.join();
    }
}

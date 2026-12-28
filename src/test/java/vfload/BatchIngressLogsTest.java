package vfload;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.time.Duration;
import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class BatchIngressLogsTest {
    @Test
    void onlyRedirectsTheTwoDebugStreamsAndRestoresTheirSettings() throws Exception {
        var context = new LoggerContext();
        var parent = context.getLogger("vf.load");
        parent.setLevel(Level.DEBUG);
        var regular = new ListAppender<ILoggingEvent>();
        regular.start();
        parent.addAppender(regular);
        var ingress = context.getLogger("vf.load.claimIngress");
        var batch = context.getLogger("vf.load.inboxBatch");
        batch.setAdditive(false);
        var output = new ArrayList<String>();
        try (var logs = new BatchIngressLogs(context, output::add, 16)) {
            ingress.debug("VF_CLAIM_ROUTE {} {} 202 [1, 2]", 8, 9);
            batch.debug("VF_INBOX_SIGNAL MATCHED {} 1 2 3", 42);
            ingress.info("main stream");
            batch.warn("non-additive");
            context.getLogger("vf.load.claimCommit").debug("worker");
        }
        assertThat(output.stream().flatMap(String::lines))
                .containsExactly(
                        "VF_INGRESS_LOG_BATCHED",
                        "VF_CLAIM_ROUTE 8 9 202 [1, 2]",
                        "VF_INBOX_SIGNAL MATCHED 42 1 2 3");
        assertThat(ingress.isAdditive()).isTrue();
        assertThat(batch.isAdditive()).isFalse();
        ingress.debug("restored");
        assertThat(regular.list)
                .extracting(ILoggingEvent::getFormattedMessage)
                .containsExactly("main stream", "worker", "restored");
    }

    @Test
    void concurrentRequestsRetainBothLinesInOrderAcrossBatchBoundaries() throws Exception {
        var context = new LoggerContext();
        var ingress = context.getLogger("vf.load.claimIngress");
        var batch = context.getLogger("vf.load.inboxBatch");
        var chunks = new ArrayList<String>();
        try (var logs = new BatchIngressLogs(context, chunks::add, 128);
                var requests = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 1024; i++) {
                int id = i;
                requests.submit(
                        () -> {
                            batch.debug("signal {}", id);
                            ingress.debug("receipt {}", id);
                        });
            }
        }
        var records = chunks.stream().flatMap(String::lines).toList();
        assertThat(records)
                .hasSize(2049)
                .doesNotHaveDuplicates()
                .startsWith("VF_INGRESS_LOG_BATCHED");
        for (int id = 0; id < 1024; id++) {
            assertThat(records).containsSubsequence("signal " + id, "receipt " + id);
        }
    }

    @Test
    void boundedQueueDrainsBothStreamsInOrderAndPreservesProducerInterrupt() throws Exception {
        var context = new LoggerContext();
        var ingress = context.getLogger("vf.load.claimIngress");
        var batch = context.getLogger("vf.load.inboxBatch");
        var ready = new CountDownLatch(1);
        var release = new CompletableFuture<Void>();
        var writer = new AtomicReference<Thread>();
        var output = new ArrayList<String>();
        var restored = new AtomicBoolean();
        try (var logs =
                new BatchIngressLogs(
                        context,
                        chunk -> {
                            writer.compareAndSet(null, Thread.currentThread());
                            ready.countDown();
                            release.join();
                            output.add(chunk);
                        },
                        2)) {
            Thread producer;
            try {
                assertThat(ready.await(3, TimeUnit.SECONDS)).isTrue();
                ingress.debug("first");
                batch.debug("second");
                producer =
                        Thread.startVirtualThread(
                                () -> {
                                    Thread.currentThread().interrupt();
                                    ingress.debug("third");
                                    restored.set(Thread.interrupted());
                                });
            } finally {
                release.complete(null);
            }
            assertThat(producer.join(Duration.ofSeconds(3))).isTrue();
        }
        assertThat(restored.get()).isTrue();
        assertThat(writer.get().isVirtual()).isFalse();
        assertThat(writer.get().isAlive()).isFalse();
        assertThat(output.get(1)).startsWith("first\nsecond");
        assertThat(output.stream().flatMap(String::lines))
                .containsExactly("VF_INGRESS_LOG_BATCHED", "first", "second", "third");
    }
}

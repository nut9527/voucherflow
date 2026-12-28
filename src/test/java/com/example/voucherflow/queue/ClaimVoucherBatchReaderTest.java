package com.example.voucherflow.queue;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.redemption.VoucherDtos;
import com.example.voucherflow.redemption.VoucherOwnerKey;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;

class ClaimVoucherBatchReaderTest {
    @Test
    void asynchronousReadersCanFillThirtyTwoSlotsWithoutWaitingForEarlierResults()
            throws Exception {
        var keys =
                LongStream.range(1, 33).mapToObj(id -> new VoucherOwnerKey(id, id + 100)).toList();
        var queried = new AtomicReference<List<VoucherOwnerKey>>();
        try (var reader =
                new ClaimVoucherBatchReader(
                        32,
                        Duration.ofMillis(300),
                        1,
                        owners -> {
                            queried.set(owners);
                            return Map.of();
                        })) {
            var responses = keys.stream().map(reader::readAsync).toList();
            for (var response : responses) assertThat(response.get(1, SECONDS)).isNull();
            assertThat(queried.get()).containsExactlyElementsOf(keys);
        }
    }

    @Test
    void coalescesPairsWithoutSharingTheVoucherWithAnotherOwner() throws Exception {
        var owned = new VoucherOwnerKey(91, 8);
        var other = new VoucherOwnerKey(91, 11);
        var detail =
                new VoucherDtos.Detail(
                        "91", "90", "12", "event", "UNUSED", null, null, null, "3", "shop", "item",
                        "rules", "code");
        var queried = new AtomicReference<List<VoucherOwnerKey>>();
        try (var threads = Executors.newVirtualThreadPerTaskExecutor();
                var reader =
                        new ClaimVoucherBatchReader(
                                2,
                                Duration.ofMillis(300),
                                1,
                                owners -> {
                                    queried.set(owners);
                                    return Map.of(owned, detail);
                                })) {
            var first = threads.submit(() -> reader.read(owned));
            var second = threads.submit(() -> reader.read(other));

            assertThat(first.get(1, SECONDS)).isEqualTo(detail);
            assertThat(second.get(1, SECONDS)).isNull();
            assertThat(queried.get()).containsExactlyInAnyOrder(owned, other);
        }
    }

    @Test
    void closingCancelsWaitsAndRejectsNewReads() throws Exception {
        var inQuery = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var owner = new VoucherOwnerKey(91, 8);
        try (var threads = Executors.newVirtualThreadPerTaskExecutor();
                var reader =
                        new ClaimVoucherBatchReader(
                                2,
                                Duration.ZERO,
                                1,
                                owners -> {
                                    inQuery.countDown();
                                    try {
                                        release.await();
                                    } catch (InterruptedException ex) {
                                        Thread.currentThread().interrupt();
                                        throw new BusinessException(ErrorCode.SYSTEM_BUSY);
                                    }
                                    return Map.of();
                                })) {
            var active = threads.submit(() -> reader.read(owner));
            assertThat(inQuery.await(1, SECONDS)).isTrue();
            var waiting = threads.submit(() -> reader.read(new VoucherOwnerKey(92, 11)));

            reader.close();

            assertThatThrownBy(() -> active.get(1, SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(BusinessException.class);
            assertThatThrownBy(() -> waiting.get(1, SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(BusinessException.class);
            assertThatThrownBy(() -> reader.read(owner))
                    .isInstanceOfSatisfying(
                            BusinessException.class,
                            failure -> assertThat(failure.code()).isEqualTo(ErrorCode.SYSTEM_BUSY));
        } finally {
            release.countDown();
        }
    }
}

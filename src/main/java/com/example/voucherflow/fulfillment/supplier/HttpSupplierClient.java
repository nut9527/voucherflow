package com.example.voucherflow.fulfillment.supplier;

import com.example.voucherflow.fulfillment.FulfillmentProperties;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import tools.jackson.databind.ObjectMapper;

/** 封装供应商发放、查单与对账单协议。通信失败或证据不匹配时不采信响应。 */
@Component
public class HttpSupplierClient implements AutoCloseable {
    public static class Unavailable extends RuntimeException {
        public Unavailable(Throwable cause) {
            super("Supplier result unavailable", cause);
        }
    }

    private final FulfillmentProperties properties;
    private final ObjectMapper json;
    private final HttpClient client;

    @org.springframework.beans.factory.annotation.Autowired
    public HttpSupplierClient(FulfillmentProperties properties, ObjectMapper json) {
        this(
                properties,
                json,
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build());
    }

    HttpSupplierClient(FulfillmentProperties properties, ObjectMapper json, HttpClient client) {
        this.properties = properties;
        this.json = json;
        this.client = client;
    }

    /** 在数据库事务之外发起远程请求，避免网络等待占用业务行锁。 */
    public SupplierProtocol.Result call(SupplierProtocol.IssueRequest request, String action) {
        requireOutsideTransaction();
        try {
            var builder = HttpRequest.newBuilder();
            if ("ISSUE".equals(action)) {
                builder.uri(URI.create(properties.getBaseUrl() + "/supplier/fulfillments"))
                        .header("Content-Type", "application/json")
                        .POST(
                                HttpRequest.BodyPublishers.ofString(
                                        json.writeValueAsString(request)));
            } else {
                builder.uri(
                                URI.create(
                                        properties.getBaseUrl()
                                                + "/supplier/fulfillments/"
                                                + request.requestNo()))
                        .GET();
            }
            var result = json.readValue(send(builder, 16384), SupplierProtocol.Result.class);
            result.validate();
            // 错号的 NOT_FOUND 不得变成本单的重发依据。只补齐本单缺少的业务字段。
            boolean missing = "NOT_FOUND".equals(result.status());
            if (!request.requestNo().equals(result.requestNo())
                    || !matches(request.productCode(), result.productCode(), missing)
                    || !matches(request.subjectRef(), result.subjectRef(), missing)) {
                throw new IllegalArgumentException("Supplier response does not match request");
            }
            if (missing) {
                return new SupplierProtocol.Result(
                        request.requestNo(),
                        request.productCode(),
                        request.subjectRef(),
                        "NOT_FOUND",
                        null,
                        null);
            }
            return result;
        } catch (RuntimeException
                | InterruptedException
                | ExecutionException
                | TimeoutException ex) {
            throw new Unavailable(ex);
        }
    }

    private static boolean matches(String expected, String actual, boolean allowMissing) {
        return actual == null ? allowMissing : actual.equals(expected);
    }

    public SupplierStatementPage statement(
            String batchId, long fromMs, long untilMs, long afterLine, int limit) {
        requireOutsideTransaction();
        SupplierStatementPage.validateRequest(batchId, fromMs, untilMs, afterLine, limit);
        try {
            var uri =
                    URI.create(
                            properties.getBaseUrl()
                                    + "/supplier/statements/"
                                    + batchId
                                    + "?fromMs="
                                    + fromMs
                                    + "&untilMs="
                                    + untilMs
                                    + "&afterLine="
                                    + afterLine
                                    + "&limit="
                                    + limit);
            var body = send(HttpRequest.newBuilder(uri).GET(), 320 * 1024);
            var page = json.readValue(body, SupplierStatementPage.class);
            page.validate(batchId, fromMs, untilMs, afterLine, limit);
            return page;
        } catch (RuntimeException
                | InterruptedException
                | ExecutionException
                | TimeoutException ex) {
            throw new Unavailable(ex);
        }
    }

    private void requireOutsideTransaction() {
        if (TransactionSynchronizationManager.isActualTransactionActive())
            throw new IllegalStateException("Supplier HTTP inside transaction");
    }

    private byte[] send(HttpRequest.Builder builder, int maxBytes)
            throws InterruptedException, ExecutionException, TimeoutException {
        var request =
                builder.timeout(Duration.ofSeconds(5))
                        .header("Authorization", "Bearer " + properties.getApiToken())
                        .build();
        var pending = client.sendAsync(request, ignored -> new BoundedBody(maxBytes));
        try {
            var response = pending.get(5, java.util.concurrent.TimeUnit.SECONDS);
            if (response.statusCode() != 200)
                throw new IllegalStateException("Supplier HTTP result unavailable");
            return response.body();
        } catch (InterruptedException ex) {
            pending.cancel(true);
            Thread.currentThread().interrupt();
            throw ex;
        } catch (ExecutionException | TimeoutException ex) {
            pending.cancel(true);
            throw ex;
        }
    }

    /** 停机时取消未完成请求，释放客户端拥有的连接与执行资源。 */
    @jakarta.annotation.PreDestroy
    @Override
    public void close() {
        client.shutdownNow();
    }

    /** 流式累计响应体大小，在读取过程中限制报文占用。 */
    private static class BoundedBody implements HttpResponse.BodySubscriber<byte[]> {
        private final HttpResponse.BodySubscriber<byte[]> delegate =
                HttpResponse.BodySubscribers.ofByteArray();
        private final int maxBytes;
        private java.util.concurrent.Flow.Subscription subscription;
        private int size;

        BoundedBody(int maxBytes) {
            this.maxBytes = maxBytes;
        }

        public java.util.concurrent.CompletionStage<byte[]> getBody() {
            return delegate.getBody();
        }

        public void onSubscribe(java.util.concurrent.Flow.Subscription value) {
            subscription = value;
            delegate.onSubscribe(value);
        }

        public void onNext(java.util.List<java.nio.ByteBuffer> buffers) {
            for (var buffer : buffers) size += buffer.remaining();
            if (size > maxBytes) {
                subscription.cancel();
                delegate.onError(new java.io.IOException("Supplier response too large"));
            } else delegate.onNext(buffers);
        }

        public void onError(Throwable error) {
            delegate.onError(error);
        }

        public void onComplete() {
            delegate.onComplete();
        }
    }
}

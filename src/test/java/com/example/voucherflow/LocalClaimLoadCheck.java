package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.voucherflow.identity.LoginPrincipal;
import com.example.voucherflow.identity.model.Role;
import com.example.voucherflow.support.MySqlIntegrationTest;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.LockSupport;
import org.apache.ibatis.executor.statement.StatementHandler;
import org.apache.ibatis.plugin.*;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.web.context.HttpSessionSecurityContextRepository;
import org.springframework.session.Session;
import org.springframework.session.SessionRepository;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.ConfigurableTransactionManager;
import org.springframework.transaction.TransactionExecution;
import org.springframework.transaction.TransactionExecutionListener;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import tools.jackson.databind.ObjectMapper;

/** 单独运行的本地领券 HTTP 压测。每次运行使用独立的 MySQL 和 Redis，每轮创建新活动。 */
@Testcontainers
@Import(LocalClaimLoadCheck.Instrumentation.class)
class LocalClaimLoadCheck extends MySqlIntegrationTest {
    @Container
    static final GenericContainer<?> REDIS =
            new GenericContainer<>("redis:7.4.2-alpine").withExposedPorts(6379);

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry properties) {
        properties.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
        properties.add("spring.data.redis.host", REDIS::getHost);
        properties.add("voucherflow.rate-limit.enabled", () -> true);
    }

    @Autowired com.example.voucherflow.campaign.mapper.CampaignMapper campaigns;
    @Autowired SessionRepository<?> sessions;
    @Autowired ObjectMapper json;
    @Autowired ClaimSql sample;
    @Autowired ConfigurableTransactionManager transactions;
    private final HttpClient http =
            HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();

    record Account(String cookie, String csrf) {}

    record Result(int status, String error, long elapsed) {}

    record Round(
            int rate,
            int seconds,
            int scheduled,
            int issued,
            int limited,
            int dropped,
            Map<Integer, Integer> errorStatus,
            Map<String, Integer> errorKinds,
            int committed,
            double issuedPerSecond,
            double successfulP95Ms,
            double sqlPerCommittedClaim,
            double meanTransactionMs,
            long innodbRowLockWaitMs) {}

    @Test
    void measureHotCampaign() throws Exception {
        int seconds = Integer.getInteger("vf.load.seconds", 40);
        int rounds = Integer.getInteger("vf.load.rounds", 3);
        List<Integer> rates =
                Arrays.stream(System.getProperty("vf.load.rates", "70,75,30").split(","))
                        .map(String::trim)
                        .map(Integer::valueOf)
                        .toList();
        int maxRate = rates.stream().mapToInt(Integer::intValue).max().orElseThrow();
        assertThat(rates).allSatisfy(rate -> assertThat(rate).isPositive());
        assertThat(seconds).isPositive();
        assertThat(rounds).isPositive();
        int accountCount = Math.max(1000, Math.multiplyExact(maxRate, seconds));
        jdbc.update("INSERT INTO stores(name) VALUES('hot-load')");
        var names = new ArrayList<Object[]>();
        for (int i = 0; i < accountCount; i++) {
            names.add(new Object[] {"load-" + i});
        }
        jdbc.batchUpdate(
                "INSERT INTO users(username,password_hash,role) VALUES(?,'load-fixture','USER')",
                names);
        List<Long> ids =
                jdbc.queryForList(
                        "SELECT id FROM users WHERE username LIKE 'load-%' ORDER BY id",
                        Long.class);
        var accounts = new ArrayList<Account>();
        try (var pool = Executors.newFixedThreadPool(16)) {
            var work = new ArrayList<Callable<Account>>();
            for (long id : ids) work.add(() -> account(id, sessions));
            for (var result : pool.invokeAll(work)) accounts.add(result.get());
        }
        transactions.addListener(sample);
        run(accounts, 40, 5);
        Path root = Path.of("").toAbsolutePath().normalize();
        Path report =
                root.resolve(System.getProperty("vf.load.output", "target/local-claim-load.json"))
                        .normalize();
        if (!report.startsWith(root))
            throw new IllegalArgumentException("Report must be inside the project");
        Files.createDirectories(report.getParent());
        var measurements = new ArrayList<Round>();
        for (int i = 0; i < rounds; i++) {
            for (int rate : rates) {
                var measured = run(accounts, rate, seconds);
                measurements.add(measured);
                Files.writeString(
                        report,
                        json.writerWithDefaultPrettyPrinter().writeValueAsString(measurements));
                System.out.println(json.writeValueAsString(measured));
            }
        }
    }

    private <S extends Session> Account account(long id, SessionRepository<S> repository)
            throws Exception {
        var principal = new LoginPrincipal(id, "load-" + id, Role.USER, null);
        var context = SecurityContextHolder.createEmptyContext();
        context.setAuthentication(
                UsernamePasswordAuthenticationToken.authenticated(
                        principal, null, principal.getAuthorities()));
        var session = repository.createSession();
        session.setAttribute(
                HttpSessionSecurityContextRepository.SPRING_SECURITY_CONTEXT_KEY, context);
        repository.save(session);
        String cookie =
                "SESSION="
                        + Base64.getEncoder()
                                .encodeToString(session.getId().getBytes(StandardCharsets.UTF_8));
        var response =
                http.send(
                        request("/api/auth/csrf").header("Cookie", cookie).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        return new Account(
                cookie, json.readTree(response.body()).path("data").path("token").asString());
    }

    private Round run(List<Account> accounts, int rate, int seconds) throws Exception {
        int count = rate * seconds;
        jdbc.update(
                """
                INSERT INTO campaigns(name,description,total_stock,stock_bucket_count,status,start_at,end_at,redeem_end_at,fulfillment_mode,created_by,
                                      store_id,redeemable_item,usage_rules)
                SELECT 'hot-load','',?,?,'ACTIVE',NOW()-INTERVAL 1 HOUR,NOW()+INTERVAL 1 HOUR,NOW()+INTERVAL 1 DAY,'LOCAL',id,
                       (SELECT id FROM stores WHERE name='hot-load'),'Coffee','In store'
                FROM users WHERE username='admin-demo'
                """,
                count,
                Integer.getInteger("vf.load.buckets", 8));
        long campaign = jdbc.queryForObject("SELECT MAX(id) FROM campaigns", Long.class);
        campaigns.initializeBuckets(campaign);
        long waits = lockWaitMs();
        sample.reset();
        var times = new ArrayList<Long>();
        int limited = 0, dropped = 0;
        var errors = new TreeMap<Integer, Integer>();
        var errorKinds = new TreeMap<String, Integer>();
        long start = System.nanoTime();
        var slots = new Semaphore(128);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var futures = new ArrayList<Future<Result>>();
            for (int i = 0; i < count; i++) {
                long due = start + i * TimeUnit.SECONDS.toNanos(1) / rate;
                while (System.nanoTime() < due) LockSupport.parkNanos(due - System.nanoTime());
                // 在途请求已满时记录为未发送，后续请求仍按原定速率到达。
                if (!slots.tryAcquire()) {
                    dropped++;
                    continue;
                }
                var customer = accounts.get(i);
                futures.add(
                        pool.submit(
                                () -> {
                                    try {
                                        var response =
                                                http.send(
                                                        request(
                                                                        "/api/campaigns/"
                                                                                + campaign
                                                                                + "/claim")
                                                                .header("Cookie", customer.cookie())
                                                                .header(
                                                                        "X-CSRF-TOKEN",
                                                                        customer.csrf())
                                                                .POST(
                                                                        HttpRequest.BodyPublishers
                                                                                .noBody())
                                                                .build(),
                                                        HttpResponse.BodyHandlers.ofString());
                                        long elapsed = System.nanoTime() - due;
                                        String error = null;
                                        if (response.statusCode() == 201) {
                                            var body = json.readTree(response.body());
                                            assertThat(body.path("code").asString())
                                                    .isEqualTo("OK");
                                            var data = body.path("data");
                                            assertThat(data.path("fulfillmentStatus").asString())
                                                    .isEqualTo("FULFILLED");
                                            assertThat(data.path("campaignId").asString())
                                                    .isEqualTo(Long.toString(campaign));
                                            assertThat(data.path("voucherId").asString())
                                                    .matches("[1-9][0-9]*");
                                            assertThat(data.path("orderId").asString())
                                                    .matches("[1-9][0-9]*");
                                        } else {
                                            assertThat(response.statusCode())
                                                    .as(response.body())
                                                    .isGreaterThanOrEqualTo(400);
                                            String code = "NON_JSON_RESPONSE";
                                            try {
                                                var value =
                                                        json.readTree(response.body()).path("code");
                                                if (value.isString()) code = value.asString();
                                            } catch (tools.jackson.core.JacksonException ignored) {
                                                // 容器可能返回 HTML 错误页，仍按原 HTTP 状态统计。
                                            }
                                            error = response.statusCode() + "_" + code;
                                        }
                                        return new Result(response.statusCode(), error, elapsed);
                                    } catch (java.io.IOException ex) {
                                        return new Result(
                                                0,
                                                ex.getClass().getSimpleName(),
                                                System.nanoTime() - due);
                                    } finally {
                                        slots.release();
                                    }
                                }));
            }
            for (var f : futures) {
                var result = f.get();
                if (result.status() == 201) times.add(result.elapsed());
                else if (result.status() == 429) limited++;
                else {
                    errors.merge(result.status(), 1, Integer::sum);
                    errorKinds.merge(result.error(), 1, Integer::sum);
                }
            }
        }
        double elapsedSeconds = (System.nanoTime() - start) / 1e9;
        long rowWait = lockWaitMs() - waits;
        times.sort(Long::compare);
        int issued = times.size();
        assertThat(
                        issued
                                + limited
                                + dropped
                                + errors.values().stream().mapToInt(Integer::intValue).sum())
                .isEqualTo(count);
        assertThat(issued).isPositive();
        // 响应丢失时订单可能已经提交，券数和库存流水按实际提交数核对。
        int committed = Math.toIntExact(sample.commits.sum());
        assertThat(committed)
                .isBetween(
                        issued,
                        issued + errors.values().stream().mapToInt(Integer::intValue).sum());
        for (String table : List.of("fulfillment_orders", "user_vouchers", "stock_ledger")) {
            assertThat(
                            jdbc.queryForObject(
                                    "SELECT COUNT(*) FROM " + table + " WHERE campaign_id=?",
                                    Integer.class,
                                    campaign))
                    .isEqualTo(table.equals("stock_ledger") ? 2 * committed : committed);
        }
        assertThat(
                        jdbc.queryForObject(
                                "SELECT issued_stock FROM campaign_stock_totals WHERE campaign_id=?",
                                Integer.class,
                                campaign))
                .isEqualTo(committed);
        for (String type : List.of("RESERVE", "CONFIRM")) {
            assertThat(
                            jdbc.queryForObject(
                                    "SELECT COUNT(*) FROM stock_ledger WHERE campaign_id=? AND entry_type=?",
                                    Integer.class,
                                    campaign,
                                    type))
                    .isEqualTo(committed);
        }
        assertThat(
                        jdbc.queryForObject(
                                "SELECT available_stock FROM campaign_stock_totals WHERE campaign_id=?",
                                Integer.class,
                                campaign))
                .isEqualTo(count - committed);
        assertThat(
                        jdbc.queryForObject(
                                "SELECT reserved_stock FROM campaign_stock_totals WHERE campaign_id=?",
                                Integer.class,
                                campaign))
                .isZero();
        return new Round(
                rate,
                seconds,
                count,
                issued,
                limited,
                dropped,
                errors,
                errorKinds,
                committed,
                issued / elapsedSeconds,
                times.get((int) Math.ceil(issued * .95) - 1) / 1e6,
                (double) sample.sql.sum() / committed,
                sample.transactionNanos.sum() / 1e6 / committed,
                rowWait);
    }

    private HttpRequest.Builder request(String path) {
        return HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(java.time.Duration.ofSeconds(15));
    }

    private long lockWaitMs() {
        return Long.parseLong(
                jdbc.queryForObject(
                        "SHOW GLOBAL STATUS LIKE 'Innodb_row_lock_time'",
                        (rs, n) -> rs.getString(2)));
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class Instrumentation {
        @Bean
        ClaimSql claimSql() {
            return new ClaimSql();
        }
    }

    /** 从事务管理器开始领取事务计到提交，另计事务内 MyBatis 语句。 */
    @Intercepts(
            @Signature(
                    type = StatementHandler.class,
                    method = "prepare",
                    args = {Connection.class, Integer.class}))
    static class ClaimSql implements Interceptor, TransactionExecutionListener {
        final LongAdder sql = new LongAdder(),
                transactionNanos = new LongAdder(),
                commits = new LongAdder();
        final ThreadLocal<StatementCount> measuring = new ThreadLocal<>();

        static class StatementCount {
            final long start = System.nanoTime();
            int value;
        }

        @Override
        public void beforeBegin(TransactionExecution tx) {
            if (RequestContextHolder.getRequestAttributes()
                            instanceof ServletRequestAttributes request
                    && request.getRequest().getRequestURI().endsWith("/claim")) {
                measuring.set(new StatementCount());
            }
        }

        @Override
        public void afterCommit(TransactionExecution tx, Throwable error) {
            var count = measuring.get();
            measuring.remove();
            if (error == null && count != null && count.value > 0) {
                commits.increment();
                sql.add(count.value);
                transactionNanos.add(System.nanoTime() - count.start);
            }
        }

        @Override
        public void afterRollback(TransactionExecution tx, Throwable error) {
            measuring.remove();
        }

        @Override
        public void afterBegin(TransactionExecution tx, Throwable error) {
            if (error != null) measuring.remove();
        }

        @Override
        public Object intercept(Invocation call) throws Throwable {
            var count = measuring.get();
            if (count != null) count.value++;
            return call.proceed();
        }

        void reset() {
            sql.reset();
            transactionNanos.reset();
            commits.reset();
        }
    }
}

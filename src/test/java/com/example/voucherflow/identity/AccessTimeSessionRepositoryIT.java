package com.example.voucherflow.identity;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import jakarta.servlet.DispatcherType;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.serializer.RedisSerializer;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.session.Session;
import org.springframework.session.SessionRepository;
import org.springframework.session.data.redis.RedisSessionRepository;
import org.springframework.session.web.http.SessionRepositoryFilter;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class AccessTimeSessionRepositoryIT {
    @Container
    static final GenericContainer<?> container =
            new GenericContainer<>("redis:7.4.2-alpine").withExposedPorts(6379);

    private static final Duration TIMEOUT = Duration.ofMinutes(15);
    private static final RedisTemplate<String, Object> redis = new RedisTemplate<>();
    private static LettuceConnectionFactory connections;
    private static SessionRepository<?> original;
    private static SessionRepository<?> optimized;
    private final Instant now = Instant.ofEpochMilli(System.currentTimeMillis());

    @BeforeAll
    static void connect() {
        connections =
                new LettuceConnectionFactory(container.getHost(), container.getMappedPort(6379));
        connections.afterPropertiesSet();
        connections.start();
        redis.setConnectionFactory(connections);
        redis.setKeySerializer(RedisSerializer.string());
        redis.setHashKeySerializer(RedisSerializer.string());
        redis.afterPropertiesSet();
        var repository = new RedisSessionRepository(redis);
        repository.setRedisKeyNamespace("vf:session");
        original = repository;
        optimized = AccessTimeSessionRepository.wrap(repository);
    }

    @AfterAll
    static void disconnect() {
        connections.destroy();
    }

    @Test
    void filterSelectsTheConfiguredRepositoryAndRenewsAnExistingCookie() throws Exception {
        for (boolean enabled : List.of(false, true)) {
            try (var context = new AnnotationConfigApplicationContext()) {
                context.setEnvironment(
                        new MockEnvironment()
                                .withProperty("voucherflow.session-store", "redis")
                                .withProperty(
                                        "voucherflow.redis-session-atomic-touch",
                                        Boolean.toString(enabled)));
                context.registerBean(
                        "redisConnectionFactory",
                        LettuceConnectionFactory.class,
                        () ->
                                new LettuceConnectionFactory(
                                        container.getHost(), container.getMappedPort(6379)));
                context.register(RedisSessionConfiguration.class);
                context.refresh();
                var selected = context.getBean(SessionRepository.class);
                assertThat(selected instanceof AccessTimeSessionRepository<?>).isEqualTo(enabled);
                String id = create(original);
                var request = new MockHttpServletRequest();
                request.setCookies(
                        new jakarta.servlet.http.Cookie(
                                "SESSION",
                                Base64.getEncoder()
                                        .encodeToString(
                                                id.getBytes(
                                                        java.nio.charset.StandardCharsets.UTF_8))));
                var response = new MockHttpServletResponse();
                context.getBean(SessionRepositoryFilter.class)
                        .doFilter(
                                request,
                                response,
                                (req, res) -> {
                                    assertThat(
                                                    req.getAttribute(
                                                            SessionRepositoryFilter
                                                                    .SESSION_REPOSITORY_ATTR))
                                            .isSameAs(selected);
                                    var session =
                                            ((jakarta.servlet.http.HttpServletRequest) req)
                                                    .getSession(false);
                                    assertThat(session.getAttribute("owner")).isEqualTo(42L);
                                    res.getOutputStream().flush();
                                });
                assertThat(original.findById(id).getLastAccessedTime())
                        .isAfter(now.minusSeconds(60));
            }
        }
    }

    @Test
    void renewBeforeAdmissionPersistsAccessTimeAndStillSavesLaterChanges() throws Exception {
        String id = create(original);
        var early = AccessTimeSessionRepository.wrap((RedisSessionRepository) original, false);
        var response = new MockHttpServletResponse();
        var post = new MockHttpServletRequest("POST", "/api/campaigns/1/claim");
        new InboxSession()
                .doFilter(
                        post,
                        response,
                        (req, res) -> {
                            var request = read(early, id, now);
                            InboxSession.renewBeforeAdmission();
                            assertThat(expiry(id)).isEqualTo(now.plus(TIMEOUT).toEpochMilli());
                            request.save();
                            request.session.setAttribute("owner", 84L);
                            request.save();
                            assertThat(original.findById(id).<Long>getAttribute("owner"))
                                    .isEqualTo(84L);

                            var logout = read(early, id, now.plusSeconds(1));
                            InboxSession.renewBeforeAdmission();
                            assertThat(InboxSession.afterFlush(id)).isNull();
                            response.setStatus(202);
                            response.flushBuffer();
                            assertThat(early.findById(id)).isSameAs(logout.session);
                            assertThat(InboxSession.afterFlush("other")).isNull();
                            early.deleteById(id);
                            assertThat(early.findById(id)).isNull();
                            logout.save();
                            assertThat(redis.hasKey(key(id))).isFalse();
                        });
        assertThat(early.findById(id)).isNull();
    }

    @Test
    void claimConflictsAndThrottlingReuseOnlySuccessfulReadOnlySavesAfterCommit() throws Exception {
        for (boolean enabled : List.of(false, true)) {
            for (int status : List.of(409, 429)) {
                String id = create(original);
                var operations = spy(redis);
                var delegate = new RedisSessionRepository(operations);
                delegate.setRedisKeyNamespace("vf:session");
                var repository = AccessTimeSessionRepository.wrap(delegate);
                var filter = new InboxSession();
                filter.requestReuse = enabled;
                var post = new MockHttpServletRequest("POST", "/api/campaigns/1/claim");
                var response = new MockHttpServletResponse();
                filter.doFilter(
                        post,
                        response,
                        (req, res) -> {
                            var current = read(repository, id, now);
                            if (status == 409) InboxSession.renewBeforeAdmission();
                            response.setStatus(status);
                            current.save();
                            assertThat(InboxSession.afterFlush(id)).isNull();
                            response.flushBuffer();
                            if (enabled) {
                                assertThat(repository.findById(id)).isSameAs(current.session);
                                assertThat(InboxSession.afterFlush("other")).isNull();
                            } else {
                                assertThat(InboxSession.afterFlush(id)).isNull();
                            }
                            current.save();
                            if (enabled) verify(operations, never()).hasKey(key(id));
                            current.session.setAttribute("owner", 84L);
                            assertThat(InboxSession.afterFlush(id)).isNull();
                            current.save();
                        });
                assertThat(InboxSession.afterFlush(id)).isNull();
                assertThat(repository.findById(id).<Long>getAttribute("owner")).isEqualTo(84L);
            }
        }
    }

    @Test
    void storeMayRereadOnceBeforeBusinessButNeverFallsBackToAnOldSession() throws Exception {
        for (String role : List.of("hot", "store")) {
            var filter = new InboxSession();
            filter.role = role;
            filter.requestReuse = true;
            var delegate = spy((RedisSessionRepository) original);
            var repository = AccessTimeSessionRepository.wrap(delegate);
            var request = new MockHttpServletRequest("POST", "/api/campaigns/1/claim");
            var id = create(original);
            var timeout = new QueryTimeoutException("test initial read");
            doThrow(timeout).doCallRealMethod().when(delegate).findById(id);
            filter.doFilter(
                    request,
                    new MockHttpServletResponse(),
                    (req, res) -> {
                        if ("hot".equals(role)) {
                            assertThatThrownBy(() -> repository.findById(id)).isSameAs(timeout);
                        } else {
                            assertThat(repository.findById(id).<Long>getAttribute("owner"))
                                    .isEqualTo(42L);
                        }
                    });
            verify(delegate, times("hot".equals(role) ? 1 : 2)).findById(id);
            if ("store".equals(role)) {
                original.deleteById(id);
                doThrow(timeout).doCallRealMethod().when(delegate).findById(id);
                filter.doFilter(
                        request,
                        new MockHttpServletResponse(),
                        (req, res) -> assertThat(repository.findById(id)).isNull());
                verify(delegate, times(4)).findById(id);
                doThrow(timeout).when(delegate).findById(id);
                assertThatThrownBy(
                                () ->
                                        filter.doFilter(
                                                request,
                                                new MockHttpServletResponse(),
                                                (req, res) -> repository.findById(id)))
                        .isSameAs(timeout);
                verify(delegate, times(6)).findById(id);
            }
        }
    }

    @Test
    void slowRereadsLimitConcurrencyAndReleasePermitsAfterTimeout() throws Exception {
        var filter = new InboxSession();
        filter.requestReuse = true;
        filter.role = "store";
        var delegate = spy((RedisSessionRepository) original);
        var repository = AccessTimeSessionRepository.wrap(delegate);
        var ready = new CountDownLatch(2);
        var release = new CountDownLatch(1);
        var timeout = new QueryTimeoutException("test read");
        var ids = List.of(create(original), create(original), create(original));
        for (String id : ids) {
            doThrow(timeout)
                    .doAnswer(
                            invocation -> {
                                ready.countDown();
                                assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
                                return invocation.callRealMethod();
                            })
                    .when(delegate)
                    .findById(id);
        }
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var reads =
                    ids.subList(0, 2).stream()
                            .map(
                                    id ->
                                            pool.submit(
                                                    () -> {
                                                        filter.doFilter(
                                                                new MockHttpServletRequest(
                                                                        "GET",
                                                                        "/api/me/vouchers/7"),
                                                                new MockHttpServletResponse(),
                                                                (req, res) ->
                                                                        assertThat(
                                                                                        repository
                                                                                                .findById(
                                                                                                        id))
                                                                                .isNotNull());
                                                        return true;
                                                    }))
                            .toList();
            try {
                assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
                assertThatThrownBy(
                                () ->
                                        filter.doFilter(
                                                new MockHttpServletRequest(
                                                        "POST", "/api/clerk/redemptions"),
                                                new MockHttpServletResponse(),
                                                (req, res) -> repository.findById(ids.getLast())))
                        .isSameAs(timeout);
                verify(delegate).findById(ids.getLast());
            } finally {
                release.countDown();
            }
            for (var read : reads) assertThat(read.get(5, TimeUnit.SECONDS)).isTrue();
        }
        doThrow(timeout).doCallRealMethod().when(delegate).findById(ids.getLast());
        filter.doFilter(
                new MockHttpServletRequest("POST", "/api/clerk/redemptions"),
                new MockHttpServletResponse(),
                (req, res) -> assertThat(repository.findById(ids.getLast())).isNotNull());
        verify(delegate, times(3)).findById(ids.getLast());
    }

    @Test
    void storeResponsesReuseOnlyTheirOwnCompletedReadOnlySave() throws Exception {
        for (String route :
                List.of("/api/campaigns/1/claim", "/api/me/vouchers/7", "/api/clerk/redemptions")) {
            String id = create(original);
            var operations = spy(redis);
            var delegate = new RedisSessionRepository(operations);
            delegate.setRedisKeyNamespace("vf:session");
            var repository = AccessTimeSessionRepository.wrap(delegate);
            var filter = new InboxSession();
            filter.requestReuse = true;
            var request =
                    new MockHttpServletRequest(route.contains("/me/") ? "GET" : "POST", route);
            var response = new MockHttpServletResponse();
            filter.doFilter(
                    request,
                    response,
                    (req, res) -> {
                        var current = read(repository, id, now);
                        current.save();
                        assertThat(InboxSession.afterFlush(id)).isNull();
                        response.setStatus(route.endsWith("/claim") ? 201 : 200);
                        response.flushBuffer();
                        assertThat(repository.findById(id)).isSameAs(current.session);
                        current.save();
                        verify(operations, never()).hasKey(key(id));
                        current.session.setAttribute("owner", 84L);
                        assertThat(InboxSession.afterFlush(id)).isNull();
                        current.save();
                    });
            assertThat(original.findById(id).<Long>getAttribute("owner")).isEqualTo(84L);
            original.deleteById(id);
            filter.doFilter(
                    request,
                    new MockHttpServletResponse(),
                    (req, res) -> assertThat(repository.findById(id)).isNull());
        }
    }

    @Test
    void asyncResultDispatchChecksRedisAgainAndSkipsOnlyTheFinalDuplicateSave() throws Exception {
        String id = create(original);
        var operations = spy(redis);
        var delegate = new RedisSessionRepository(operations);
        delegate.setRedisKeyNamespace("vf:session");
        var repository = AccessTimeSessionRepository.wrap(delegate);
        var filter = new InboxSession();
        filter.requestReuse = true;
        var wait = new MockHttpServletRequest("GET", "/api/me/claims/1/wait");
        var response = new MockHttpServletResponse();
        var first = read(repository, id, now);
        filter.doFilter(wait, response, (req, res) -> first.save());
        wait.setDispatcherType(DispatcherType.ASYNC);
        filter.doFilter(
                wait,
                response,
                (req, res) -> {
                    var fresh = repository.findById(id);
                    assertThat(fresh).isNotNull().isNotSameAs(first.session);
                    first.save();
                    assertThat(InboxSession.afterFlush(id)).isNull();
                    response.flushBuffer();
                    assertThat(repository.findById(id)).isSameAs(fresh);
                    first.save();
                    verify(operations).hasKey(key(id));
                });
        assertThat(InboxSession.afterFlush(id)).isNull();
        original.deleteById(id);
        filter.doFilter(
                wait,
                new MockHttpServletResponse(),
                (req, res) -> {
                    assertThat(repository.findById(id)).isNull();
                    assertThatThrownBy(first::save).isInstanceOf(IllegalStateException.class);
                });
        assertThat(original.findById(id)).isNull();
    }

    @Test
    void logoutOrTimeoutBeforeAdmissionFailsWithoutWritingAgainOnFlush() throws Exception {
        var early = AccessTimeSessionRepository.wrap((RedisSessionRepository) original, false);
        var post = new MockHttpServletRequest("POST", "/api/campaigns/1/claim");
        new InboxSession()
                .doFilter(
                        post,
                        new MockHttpServletResponse(),
                        (req, res) -> {
                            String id = create(original);
                            var revoked = read(early, id, now);
                            original.deleteById(id);
                            assertThatThrownBy(InboxSession::renewBeforeAdmission)
                                    .isInstanceOfSatisfying(
                                            BusinessException.class,
                                            ex ->
                                                    assertThat(ex.code())
                                                            .isEqualTo(ErrorCode.UNAUTHENTICATED));
                            revoked.save();
                            assertThat(redis.hasKey(key(id))).isFalse();

                            var timeout = read(early, create(original), now);
                            var failing = mock(RedisConnectionFactory.class);
                            when(failing.getConnection())
                                    .thenThrow(new QueryTimeoutException("test timeout"));
                            try {
                                redis.setConnectionFactory(failing);
                                assertThatThrownBy(InboxSession::renewBeforeAdmission)
                                        .isInstanceOfSatisfying(
                                                BusinessException.class,
                                                ex ->
                                                        assertThat(ex.code())
                                                                .isEqualTo(ErrorCode.SYSTEM_BUSY));
                                timeout.save();
                                timeout.save();
                            } finally {
                                redis.setConnectionFactory(connections);
                            }
                        });
    }

    @Test
    void concurrentShorterTimeoutIsNotReplacedByAStaleReader() {
        String id = create(original);
        var reader = read(optimized, id, now);
        var change = read(original, id, now.minusSeconds(5));
        change.session.setMaxInactiveInterval(Duration.ofMinutes(2));
        change.save();
        reader.save();
        assertThat(expiry(id)).isEqualTo(now.plusSeconds(115).toEpochMilli());
        assertThat(original.findById(id).getMaxInactiveInterval()).isEqualTo(Duration.ofMinutes(2));
    }

    @Test
    void creationAndRenewalRemainReadableByTheOriginalRepository() {
        String id = create(optimized);
        assertThat(original.findById(id).<Long>getAttribute("owner")).isEqualTo(42L);
        assertThat(expiry(id)).isEqualTo(now.minusSeconds(60).plus(TIMEOUT).toEpochMilli());
        var request = read(optimized, id, now);
        request.save();
        request.save();
        var stored = original.findById(id);
        assertThat(stored.getLastAccessedTime()).isEqualTo(now);
        assertThat(stored.getMaxInactiveInterval()).isEqualTo(TIMEOUT);
        assertThat(stored.<Long>getAttribute("owner")).isEqualTo(42L);
        assertThat(expiry(id)).isEqualTo(now.plus(TIMEOUT).toEpochMilli());
    }

    @Test
    void lateReadDoesNotShortenRenewalOrOverwriteAnotherRequestsAttributes() {
        String id = create(original);
        var late = read(optimized, id, now.minusSeconds(30));
        var writer = read(original, id, now.minusSeconds(20));
        writer.session.setAttribute("owner", 84L);
        writer.save();
        read(optimized, id, now).save();
        late.save();
        assertThat(original.findById(id).getLastAccessedTime()).isEqualTo(now);
        assertThat(optimized.findById(id).<Long>getAttribute("owner")).isEqualTo(84L);
        assertThat(expiry(id)).isEqualTo(now.plus(TIMEOUT).toEpochMilli());
    }

    @Test
    void expiredSessionCannotBeRevivedByAnOutstandingRead() {
        String id = create(original);
        var request = read(optimized, id, now);
        redis.expireAt(key(id), Instant.EPOCH);
        assertThat(optimized.findById(id)).isNull();
        assertThatThrownBy(request::save).isInstanceOf(IllegalStateException.class);
        assertThat(redis.hasKey(key(id))).isFalse();
    }

    @Test
    void secondSaveStillChecksForLogoutAfterResponseCommit() {
        String id = create(original);
        var request = read(optimized, id, now);
        request.save();
        original.deleteById(id);
        assertThatThrownBy(request::save).isInstanceOf(IllegalStateException.class);
        assertThat(redis.hasKey(key(id))).isFalse();
    }

    @Test
    void racingLogoutCannotLeaveAPartialSession() throws Exception {
        String id = create(original);
        var request = read(optimized, id, now);
        var start = new CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var renewal =
                    pool.submit(
                            () -> {
                                start.await();
                                try {
                                    request.save();
                                } catch (IllegalStateException invalidated) {
                                    // Logout may have removed the key before the renewal.
                                    assertThat(redis.hasKey(key(id))).isFalse();
                                }
                                return null;
                            });
            var logout =
                    pool.submit(
                            () -> {
                                start.await();
                                optimized.deleteById(id);
                                return null;
                            });
            start.countDown();
            renewal.get(5, TimeUnit.SECONDS);
            logout.get(5, TimeUnit.SECONDS);
        }
        assertThat(redis.hasKey(key(id))).isFalse();
    }

    @Test
    void attributeChangesAfterFirstSaveArePersisted() {
        String id = create(original);
        var request = read(optimized, id, now);
        request.save();
        request.session.removeAttribute("owner");
        request.session.setAttribute("updated", true);
        request.save();
        var stored = original.findById(id);
        assertThat(stored.getAttributeNames()).doesNotContain("owner");
        assertThat(stored.<Boolean>getAttribute("updated")).isTrue();
    }

    @Test
    void changedSessionIdAndExplicitlyShortenedTimeoutUseTheOriginalSemantics() {
        String id = create(original);
        var login = read(optimized, id, now.minusSeconds(10));
        String replacement = login.session.changeSessionId();
        login.save();
        assertThat(original.findById(id)).isNull();
        assertThat(original.findById(replacement).<Long>getAttribute("owner")).isEqualTo(42L);
        var update = read(optimized, replacement, now);
        update.session.setMaxInactiveInterval(Duration.ofMinutes(2));
        update.save();
        assertThat(original.findById(replacement).getMaxInactiveInterval())
                .isEqualTo(Duration.ofMinutes(2));
        assertThat(expiry(replacement)).isEqualTo(now.plusSeconds(120).toEpochMilli());
    }

    private <S extends Session> String create(SessionRepository<S> repository) {
        var session = repository.createSession();
        session.setAttribute("owner", 42L);
        session.setMaxInactiveInterval(TIMEOUT);
        session.setLastAccessedTime(now.minusSeconds(60));
        repository.save(session);
        return session.getId();
    }

    private static <S extends Session> Request<S> read(
            SessionRepository<S> repository, String id, Instant at) {
        var session = repository.findById(id);
        assertThat(session).isNotNull();
        session.setLastAccessedTime(at);
        return new Request<>(repository, session);
    }

    private record Request<S extends Session>(SessionRepository<S> repository, S session) {
        void save() {
            repository.save(session);
        }
    }

    private static String key(String id) {
        return "vf:session:sessions:" + id;
    }

    private static Long expiry(String id) {
        var script =
                new DefaultRedisScript<>("return redis.call('PEXPIRETIME', KEYS[1])", Long.class);
        return redis.execute(script, List.of(key(id)));
    }
}

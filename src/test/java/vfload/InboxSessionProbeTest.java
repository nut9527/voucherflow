package vfload;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.example.voucherflow.queue.ClaimIngressTiming;
import com.example.voucherflow.queue.ClaimIngressTiming.SessionFailure;
import com.example.voucherflow.queue.ClaimIngressTiming.SessionOperation;
import io.lettuce.core.RedisCommandTimeoutException;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.connection.RedisHashCommands;
import org.springframework.data.redis.connection.RedisKeyCommands;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.RedisOperations;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.session.MapSession;
import org.springframework.session.MapSessionRepository;
import org.springframework.session.Session;
import org.springframework.session.SessionRepository;
import org.springframework.session.data.redis.RedisSessionRepository;

class InboxSessionProbeTest {
    private final RedisOperations<String, Object> redis = mock();

    @Test
    void preservesRepositoryTypeAndOnlyTimesReceiptSaves() {
        var processor = InboxTimingProbe.inboxSessionTiming();
        assertThat(processor.postProcessAfterInitialization(redis, "redis")).isSameAs(redis);
        HashOperations<String, Object, Object> hashes = mock();
        when(redis.opsForHash()).thenReturn(hashes);
        var repository = instrumentedRepository();
        assertThat(repository.getSessionRedisOperations()).isSameAs(redis);
        try (var timings = mockStatic(ClaimIngressTiming.class)) {
            saveNewSession(repository);
            timings.verify(() -> ClaimIngressTiming.sessionSaved(anyLong()), never());
            timings.when(ClaimIngressTiming::timingReceipt).thenReturn(true);
            saveNewSession(repository);
            timings.verify(() -> ClaimIngressTiming.sessionSaved(anyLong()));
            timings.verify(
                    () -> ClaimIngressTiming.sessionSaveFailed(any(), any(), anyLong(), anyLong()),
                    never());
        }
        verify(hashes, times(2)).putAll(anyString(), anyMap());
    }

    @Test
    void timesFailedSaveAndRethrowsOriginalFailure() {
        var repository = instrumentedRepository();
        var failure = new IllegalStateException("unavailable");
        when(redis.opsForHash()).thenThrow(failure);
        try (var timings = mockStatic(ClaimIngressTiming.class)) {
            timings.when(ClaimIngressTiming::timingReceipt).thenReturn(true);
            assertThatThrownBy(() -> saveNewSession(repository)).isSameAs(failure);
            timings.verify(
                    () ->
                            ClaimIngressTiming.sessionSaveFailed(
                                    isNull(), eq(SessionFailure.OTHER), eq(0L), anyLong()));
            timings.verify(() -> ClaimIngressTiming.sessionSaved(anyLong()));
        }
        verify(redis).opsForHash();
    }

    @Test
    void attributesAPropagatedCommandTimeoutButNotAnEarlierRecoveredFailure() {
        var factory = mock(RedisConnectionFactory.class);
        var connection = mock(RedisConnection.class);
        var keys = mock(RedisKeyCommands.class);
        when(factory.getConnection()).thenReturn(connection);
        when(connection.keyCommands()).thenReturn(keys);
        var failure =
                new QueryTimeoutException("private", new RedisCommandTimeoutException("private"));
        when(keys.exists(any(byte[].class))).thenThrow(failure);
        var template = new RedisTemplate<String, Object>();
        template.setConnectionFactory(factory);
        template.afterPropertiesSet();
        var probe = InboxTimingProbe.inboxSessionTiming();
        probe.postProcessAfterInitialization(
                new RedisSessionRepository(template), "redisSessionRepository");
        var sessions =
                new MapSessionRepository(new HashMap<>()) {
                    @Override
                    public void save(MapSession session) {
                        try {
                            template.getRequiredConnectionFactory()
                                    .getConnection()
                                    .keyCommands()
                                    .exists(new byte[0]);
                        } catch (QueryTimeoutException timeout) {
                            if (session.getAttribute("recovered") == null)
                                throw new IllegalStateException("wrapper", timeout);
                            throw new IllegalStateException("Session was invalidated");
                        }
                    }
                };
        var repository =
                (SessionRepository<?>)
                        probe.postProcessAfterInitialization(sessions, "sessionRepository");
        try (var timings = mockStatic(ClaimIngressTiming.class)) {
            timings.when(ClaimIngressTiming::timingReceipt).thenReturn(true);
            assertThatThrownBy(() -> saveNewSession(repository)).hasCause(failure);
            timings.verify(
                    () ->
                            ClaimIngressTiming.sessionSaveFailed(
                                    eq(SessionOperation.EXISTS),
                                    eq(SessionFailure.TIMEOUT),
                                    anyLong(),
                                    anyLong()));
            assertThatThrownBy(() -> saveRecoveredSession(repository))
                    .hasMessage("Session was invalidated");
            timings.verify(
                    () ->
                            ClaimIngressTiming.sessionSaveFailed(
                                    isNull(), eq(SessionFailure.INVALIDATED), eq(0L), anyLong()));
        }
    }

    @Test
    void hashTimeoutWithoutACommandEventStillReportsTheSynchronousCallAndRethrows() {
        var factory = mock(RedisConnectionFactory.class);
        var connection = mock(RedisConnection.class);
        var hashes = mock(RedisHashCommands.class);
        when(factory.getConnection()).thenReturn(connection);
        when(connection.hashCommands()).thenReturn(hashes);
        var failure =
                new QueryTimeoutException("private", new RedisCommandTimeoutException("private"));
        doThrow(failure).when(hashes).hMSet(any(byte[].class), anyMap());
        var template = new RedisTemplate<String, Object>();
        template.setConnectionFactory(factory);
        template.afterPropertiesSet();
        var probe = InboxTimingProbe.inboxSessionTiming();
        probe.postProcessAfterInitialization(
                new RedisSessionRepository(template), "redisSessionRepository");
        var sessions =
                new MapSessionRepository(new HashMap<>()) {
                    @Override
                    public void save(MapSession session) {
                        template.getRequiredConnectionFactory()
                                .getConnection()
                                .hashCommands()
                                .hMSet(new byte[0], Map.of());
                    }
                };
        var repository =
                (SessionRepository<?>)
                        probe.postProcessAfterInitialization(sessions, "sessionRepository");
        try (var timings = mockStatic(ClaimIngressTiming.class)) {
            timings.when(ClaimIngressTiming::timingReceipt).thenReturn(true);
            assertThatThrownBy(() -> saveNewSession(repository)).isSameAs(failure);
            timings.verify(
                    () ->
                            ClaimIngressTiming.hashWrite(
                                    anyLong(), eq(0L), eq(0L), anyLong(), eq(true)));
            timings.verify(
                    () ->
                            ClaimIngressTiming.sessionSaveFailed(
                                    eq(SessionOperation.HASH_WRITE),
                                    eq(SessionFailure.TIMEOUT),
                                    anyLong(),
                                    anyLong()));
            assertThat(SessionCommandProbe.current()).isNull();
        }
    }

    @Test
    void distinguishesConnectionAcquisitionFromFailedCommands() {
        var factory = mock(RedisConnectionFactory.class);
        var failure = new RedisConnectionFailureException("private");
        when(factory.getConnection()).thenThrow(failure);
        var template = new RedisTemplate<String, Object>();
        template.setConnectionFactory(factory);
        template.afterPropertiesSet();
        var repository =
                (RedisSessionRepository)
                        InboxTimingProbe.inboxSessionTiming()
                                .postProcessAfterInitialization(
                                        new RedisSessionRepository(template), "sessionRepository");
        try (var timings = mockStatic(ClaimIngressTiming.class)) {
            timings.when(ClaimIngressTiming::timingReceipt).thenReturn(true);
            assertThatThrownBy(() -> saveNewSession(repository)).isSameAs(failure);
            timings.verify(
                    () ->
                            ClaimIngressTiming.sessionSaveFailed(
                                    eq(SessionOperation.ACQUIRE),
                                    eq(SessionFailure.CONNECTION),
                                    anyLong(),
                                    anyLong()));
        }
    }

    private static <S extends Session> void saveRecoveredSession(SessionRepository<S> repository) {
        var session = repository.createSession();
        session.setAttribute("recovered", true);
        repository.save(session);
    }

    private RedisSessionRepository instrumentedRepository() {
        return (RedisSessionRepository)
                InboxTimingProbe.inboxSessionTiming()
                        .postProcessAfterInitialization(
                                new RedisSessionRepository(redis), "sessionRepository");
    }

    private static <S extends Session> void saveNewSession(SessionRepository<S> repository) {
        repository.save(repository.createSession());
    }
}

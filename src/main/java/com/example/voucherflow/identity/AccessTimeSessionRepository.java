package com.example.voucherflow.identity;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.infrastructure.HttpObservation;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.core.RedisOperations;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.data.redis.serializer.RedisSerializer;
import org.springframework.session.Session;
import org.springframework.session.SessionRepository;
import org.springframework.session.data.redis.RedisSessionRepository;

/** 仅用于 Spring Session 的 ON_SAVE / ON_SET_ATTRIBUTE 配置和 Redis 7 以上。 */
final class AccessTimeSessionRepository<S extends Session>
        implements SessionRepository<AccessTimeSessionRepository.Tracked> {
    private static final Logger log = LoggerFactory.getLogger(AccessTimeSessionRepository.class);
    // 只续期仍然存在且超时策略未变的会话。并发请求乱序结束时，保留更晚的访问时间。
    private static final RedisScript<String> TOUCH =
            RedisScript.of(
                    """
            local key = KEYS[1]
            if redis.call('HEXISTS', key, 'creationTime') == 0 then return 'MISSING' end
            if redis.call('HGET', key, 'maxInactiveInterval') ~= ARGV[3] then return 'UNCHANGED' end
            if redis.call('PEXPIRETIME', key) >= tonumber(ARGV[2]) then return 'UNCHANGED' end
            redis.call('HSET', key, 'lastAccessedTime', ARGV[1])
            redis.call('PEXPIREAT', key, ARGV[2])
            return 'UPDATED'
            """,
                    String.class);
    private final SessionRepository<S> delegate;
    private final RedisOperations<String, Object> redis;
    private final RedisSerializer<Object> values;
    private final boolean atomicTouch;
    // 一次短暂停顿可同时卡住多笔读取。限制排队总数和实际重查并发，避免恢复时集中重放。
    private final Semaphore pendingRetries = new Semaphore(16);
    private final Semaphore readRetries = new Semaphore(2, true);

    static SessionRepository<Tracked> wrap(RedisSessionRepository repository) {
        return wrap(repository, true);
    }

    static SessionRepository<Tracked> wrap(RedisSessionRepository repository, boolean atomicTouch) {
        return new AccessTimeSessionRepository<>(
                repository, repository.getSessionRedisOperations(), atomicTouch);
    }

    @SuppressWarnings("unchecked")
    private AccessTimeSessionRepository(
            SessionRepository<S> delegate,
            RedisOperations<String, Object> redis,
            boolean atomicTouch) {
        this.delegate = delegate;
        this.redis = redis;
        this.values = (RedisSerializer<Object>) redis.getHashValueSerializer();
        this.atomicTouch = atomicTouch;
    }

    @Override
    public Tracked createSession() {
        return new Tracked(delegate.createSession(), delegate, true);
    }

    @Override
    public void deleteById(String id) {
        InboxSession.bind(null, this);
        delegate.deleteById(id);
    }

    @Override
    public Tracked findById(String id) {
        var renewed = InboxSession.afterFlush(id);
        if (renewed != null) return renewed;
        var trace = HttpObservation.current();
        long start = System.nanoTime();
        S existing;
        try {
            existing = delegate.findById(id);
        } catch (QueryTimeoutException timeout) {
            existing = rereadStoreSession(id, timeout);
        } finally {
            if (trace != null) trace.session(System.nanoTime() - start);
        }
        var session = existing == null ? null : new Tracked(existing, delegate, false);
        InboxSession.bind(session, this);
        return session;
    }

    private S rereadStoreSession(String id, QueryTimeoutException timeout) {
        if (!InboxSession.takeInitialReadRetry() || !pendingRetries.tryAcquire()) throw timeout;
        try {
            if (!readRetries.tryAcquire(200, TimeUnit.MILLISECONDS)) throw timeout;
            try {
                log.warn("VF_SESSION_READ_RETRY");
                return delegate.findById(id);
            } finally {
                readRetries.release();
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw timeout;
        } finally {
            pendingRetries.release();
        }
    }

    // 已登录的只读请求在入队前完成续期。失败也在这里结束，过滤器退出时不再补写。
    void renewForInbox(Tracked session) {
        if (session.fullSave || session.getMaxInactiveInterval().getSeconds() <= 0) return;
        session.renewedBeforeAdmission = true;
        session.touched = false;
        var trace = HttpObservation.current();
        long start = System.nanoTime();
        try {
            if (!touch(session)) throw new BusinessException(ErrorCode.UNAUTHENTICATED);
        } catch (DataAccessException ex) {
            throw new BusinessException(ErrorCode.SYSTEM_BUSY, "会话续期失败，请稍后重试");
        } finally {
            if (trace != null) trace.session(System.nanoTime() - start);
        }
    }

    @Override
    public void save(Tracked session) {
        if (session.readOnlyAfterRenewal() || InboxSession.alreadySaved(session)) return;
        var trace = HttpObservation.current();
        long start = System.nanoTime();
        try {
            persist(session);
        } finally {
            if (trace != null) trace.session(System.nanoTime() - start);
        }
    }

    private void persist(Tracked session) {
        if (session.fullSave
                || !atomicTouch
                || session.getMaxInactiveInterval().getSeconds() <= 0) {
            session.saveOriginal.run();
            return;
        }
        boolean present =
                session.touched ? touch(session) : Boolean.TRUE.equals(redis.hasKey(key(session)));
        if (!present) throw new IllegalStateException("Session was invalidated");
        session.touched = false;
        InboxSession.saved(session);
    }

    private static String key(Tracked session) {
        return RedisSessionConfiguration.NAMESPACE + ":sessions:" + session.getId();
    }

    private boolean touch(Tracked session) {
        long seconds = session.getMaxInactiveInterval().getSeconds();
        long access = session.getLastAccessedTime().toEpochMilli();
        long deadline = Instant.ofEpochMilli(access).plusSeconds(seconds).toEpochMilli();
        String result =
                redis.execute(
                        TOUCH,
                        RedisSerializer.byteArray(),
                        RedisSerializer.string(),
                        List.of(key(session)),
                        values.serialize(access),
                        Long.toString(deadline).getBytes(StandardCharsets.US_ASCII),
                        values.serialize(Math.toIntExact(seconds)));
        return "UPDATED".equals(result) || "UNCHANGED".equals(result);
    }

    // 新会话或发生属性、ID、超时变更后，所有后续保存均由原仓库处理。
    static final class Tracked implements Session {
        private final Session original;
        private final Runnable saveOriginal;
        private boolean fullSave;
        private boolean touched;
        private boolean renewedBeforeAdmission;

        boolean readOnly() {
            return !fullSave && !touched;
        }

        boolean readOnlyAfterRenewal() {
            return renewedBeforeAdmission && readOnly();
        }

        private <S extends Session> Tracked(
                S original, SessionRepository<S> repository, boolean fullSave) {
            this.original = original;
            this.saveOriginal = () -> repository.save(original);
            this.fullSave = fullSave;
        }

        @Override
        public String getId() {
            return original.getId();
        }

        @Override
        public Instant getCreationTime() {
            return original.getCreationTime();
        }

        @Override
        public Instant getLastAccessedTime() {
            return original.getLastAccessedTime();
        }

        @Override
        public Duration getMaxInactiveInterval() {
            return original.getMaxInactiveInterval();
        }

        @Override
        public boolean isExpired() {
            return original.isExpired();
        }

        @Override
        public <T> T getAttribute(String name) {
            return original.getAttribute(name);
        }

        @Override
        public Set<String> getAttributeNames() {
            return original.getAttributeNames();
        }

        @Override
        public void setLastAccessedTime(Instant time) {
            original.setLastAccessedTime(time);
            touched = true;
        }

        @Override
        public void setAttribute(String name, Object value) {
            fullSave = true;
            original.setAttribute(name, value);
        }

        @Override
        public void removeAttribute(String name) {
            fullSave = true;
            original.removeAttribute(name);
        }

        @Override
        public String changeSessionId() {
            fullSave = true;
            return original.changeSessionId();
        }

        @Override
        public void setMaxInactiveInterval(Duration interval) {
            fullSave = true;
            original.setMaxInactiveInterval(interval);
        }
    }
}

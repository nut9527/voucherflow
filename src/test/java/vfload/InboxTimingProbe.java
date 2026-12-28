package vfload;

import com.example.voucherflow.queue.ClaimIngressTiming;
import com.example.voucherflow.queue.ClaimIngressTiming.SessionFailure;
import com.example.voucherflow.queue.ClaimIngressTiming.SessionOperation;
import com.example.voucherflow.queue.InboxBatchTiming;
import com.example.voucherflow.queue.InboxBorrowTiming;
import com.mysql.cj.jdbc.JdbcConnection;
import com.zaxxer.hikari.HikariDataSource;
import io.lettuce.core.RedisCommandTimeoutException;
import io.lettuce.core.RedisConnectionException;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeoutException;
import org.aopalliance.intercept.MethodInterceptor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.jdbc.autoconfigure.DataSourceProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.core.Ordered;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.session.SessionRepository;
import org.springframework.session.data.redis.RedisSessionRepository;
import org.springframework.web.filter.OncePerRequestFilter;

/** Only loaded by the benchmark's separate hot API, never by store or worker processes. */
@Configuration(proxyBeanMethods = false)
@Import(IsolatedSessionRedis.class)
public class InboxTimingProbe {
    @Bean(destroyMethod = "close")
    @ConditionalOnProperty(name = "voucherflow.load.batch-ingress-logs", havingValue = "true")
    BatchIngressLogs batchIngressLogs() {
        return new BatchIngressLogs();
    }

    @Bean
    DispatchProbe dispatchProbe() {
        return new DispatchProbe();
    }

    @Bean(destroyMethod = "")
    @ConditionalOnProperty(name = "voucherflow.load.listener-probe", havingValue = "true")
    HotListenerProbe hotListenerProbe(tools.jackson.databind.ObjectMapper json) {
        return new HotListenerProbe(json);
    }

    @Bean
    public static EntryProbe loadEntryProbe() {
        return new EntryProbe();
    }

    // Test-only hot API. Count the first observed request, including preheat, without exposing
    // connection IDs.
    public static final class EntryProbe extends OncePerRequestFilter implements Ordered {
        private static final Logger log = LoggerFactory.getLogger("vf.load.claimIngress");
        private final Set<String> observed = ConcurrentHashMap.newKeySet();

        @Override
        public int getOrder() {
            return Ordered.HIGHEST_PRECEDENCE;
        }

        @Override
        protected void doFilterInternal(
                HttpServletRequest request, HttpServletResponse response, FilterChain chain)
                throws ServletException, IOException {
            long now = System.currentTimeMillis();
            if (request.getRequestURI().startsWith("/api/")) {
                boolean first = observed.add(request.getServletConnection().getConnectionId());
                response.setHeader("X-VF-Load-Entry", (first ? "first " : "reuse ") + now);
            }
            SessionCommandProbe probe = null;
            if (log.isDebugEnabled()
                    && "POST".equals(request.getMethod())
                    && request.getRequestURI().startsWith("/api/campaigns/")
                    && request.getRequestURI().endsWith("/claim")) {
                var values = request.getHeaders("X-VF-Load-Sequence");
                if (values != null && values.hasMoreElements()) {
                    String sequence = values.nextElement();
                    if (!values.hasMoreElements()) probe = SessionCommandProbe.enter(sequence);
                }
            }
            try {
                chain.doFilter(request, response);
            } finally {
                if (probe != null) {
                    String detail = probe.finish();
                    if (detail != null) log.debug("{}", detail);
                    if (probe.resumeLine() != null) log.debug("{}", probe.resumeLine());
                }
            }
        }
    }

    @Bean
    public static BeanPostProcessor inboxSessionTiming() {
        return new SessionTiming();
    }

    // The probe JAR includes named nested classes. Keep the concrete repository type for Spring
    // Session.
    private static final class SessionTiming implements BeanPostProcessor {
        private record CommandFailure(SessionOperation operation, long nanos, Throwable error) {}

        private static final CommandFailure NO_FAILURE = new CommandFailure(null, 0, null);
        private final ThreadLocal<CommandFailure> saving = new ThreadLocal<>();

        @Override
        public Object postProcessAfterInitialization(Object bean, String name) {
            // Install before the first connection; each connection copies the client's current
            // listeners.
            if (bean instanceof LettuceConnectionFactory factory && factory.isRunning())
                factory.getRequiredNativeClient().addListener(SessionCommandProbe.LISTENER);
            if (!(bean instanceof SessionRepository<?>)) return bean;
            if (bean instanceof RedisSessionRepository repository
                    && repository.getSessionRedisOperations()
                            instanceof RedisTemplate<?, ?> template) {
                // Spring Session owns its own template. Leave the application's Redis connections
                // alone.
                template.setConnectionFactory(
                        observeFactory(template.getRequiredConnectionFactory()));
            }
            var proxy = new ProxyFactory(bean);
            proxy.setProxyTargetClass(bean instanceof RedisSessionRepository);
            proxy.addAdvice(
                    (MethodInterceptor)
                            invocation -> {
                                var probe = SessionCommandProbe.current();
                                if (probe != null
                                        && "findById".equals(invocation.getMethod().getName())
                                        && !probe.reading) {
                                    probe.reading = true;
                                    long start = System.nanoTime();
                                    try {
                                        Object result = invocation.proceed();
                                        probe.find(
                                                System.nanoTime() - start,
                                                result == null ? "MISS" : "HIT");
                                        return result;
                                    } catch (Throwable failure) {
                                        probe.find(
                                                System.nanoTime() - start,
                                                classify(failure).name());
                                        throw failure;
                                    } finally {
                                        probe.reading = false;
                                    }
                                }
                                if (!invocation.getMethod().getName().equals("save")
                                        || !ClaimIngressTiming.timingReceipt()
                                        || saving.get() != null) return invocation.proceed();
                                saving.set(NO_FAILURE);
                                long start = System.nanoTime();
                                try {
                                    return invocation.proceed();
                                } catch (Throwable failure) {
                                    reportFailure(failure, System.nanoTime() - start);
                                    throw failure;
                                } finally {
                                    saving.remove();
                                    ClaimIngressTiming.sessionSaved(System.nanoTime() - start);
                                }
                            });
            return proxy.getProxy();
        }

        private void reportFailure(Throwable failure, long elapsed) {
            // An operation may have recovered (e.g. EVALSHA followed by EVAL). Attribute only a
            // propagated failure.
            var command = saving.get();
            var failed = NO_FAILURE;
            var kind = classify(failure);
            for (int depth = 0; depth < 8 && failure != null; depth++, failure = failure.getCause())
                if (failure == command.error()) failed = command;
            ClaimIngressTiming.sessionSaveFailed(failed.operation(), kind, failed.nanos(), elapsed);
        }

        private SessionFailure classify(Throwable failure) {
            var kind = SessionFailure.OTHER;
            for (int depth = 0;
                    depth < 8 && failure != null;
                    depth++, failure = failure.getCause()) {
                if (failure instanceof QueryTimeoutException
                        || failure instanceof RedisCommandTimeoutException
                        || failure instanceof TimeoutException
                        || failure instanceof SocketTimeoutException) kind = SessionFailure.TIMEOUT;
                else if (kind != SessionFailure.TIMEOUT
                        && (failure instanceof RedisConnectionFailureException
                                || failure instanceof RedisConnectionException
                                || failure instanceof SocketException))
                    kind = SessionFailure.CONNECTION;
                else if (failure instanceof IllegalStateException
                        && "Session was invalidated".equals(failure.getMessage()))
                    kind = SessionFailure.INVALIDATED;
                else if (kind == SessionFailure.OTHER && failure instanceof DataAccessException)
                    kind = SessionFailure.DATA_ACCESS;
            }
            return kind;
        }

        private RedisConnectionFactory observeFactory(RedisConnectionFactory factory) {
            return (RedisConnectionFactory)
                    Proxy.newProxyInstance(
                            factory.getClass().getClassLoader(),
                            new Class<?>[] {RedisConnectionFactory.class},
                            (proxy, method, args) -> {
                                if (!method.getName().equals("getConnection"))
                                    return invokeTarget(factory, method, args);
                                if (saving.get() == null) {
                                    var probe = SessionCommandProbe.current();
                                    var connection = invokeTarget(factory, method, args);
                                    if (probe == null || !probe.reading) return connection;
                                    return observeCommands(connection, RedisConnection.class);
                                }
                                var connection =
                                        measured(factory, method, args, SessionOperation.ACQUIRE);
                                return observeCommands(connection, RedisConnection.class);
                            });
        }

        private Object observeCommands(Object target, Class<?> api) {
            return Proxy.newProxyInstance(
                    api.getClassLoader(),
                    new Class<?>[] {api},
                    (proxy, method, args) -> {
                        switch (method.getName()) {
                            case "keyCommands", "hashCommands", "scriptingCommands":
                                return observeCommands(
                                        invokeTarget(target, method, args), method.getReturnType());
                            case "hGetAll":
                                return measured(target, method, args, null);
                            case "exists":
                                return measured(target, method, args, SessionOperation.EXISTS);
                            case "hMSet", "hSet":
                                return measured(target, method, args, SessionOperation.HASH_WRITE);
                            case "pExpireAt", "expireAt":
                                return measured(target, method, args, SessionOperation.EXPIRE);
                            case "evalSha", "eval":
                                return measured(target, method, args, SessionOperation.SCRIPT);
                            default:
                                return invokeTarget(target, method, args);
                        }
                    });
        }

        private Object measured(
                Object target, Method method, Object[] args, SessionOperation operation)
                throws Throwable {
            var probe =
                    switch (operation) {
                        case ACQUIRE -> null;
                        case HASH_WRITE -> SessionCommandProbe.forHashWrite();
                        case null, default -> SessionCommandProbe.current();
                    };
            long start = System.nanoTime();
            if (probe != null) {
                String name =
                        operation != null
                                ? operation.name()
                                : ClaimIngressTiming.timingReceipt() ? "RECEIPT_READ" : "READ";
                probe.begin(name, start);
            }
            Throwable error = null;
            try {
                return invokeTarget(target, method, args);
            } catch (Throwable failure) {
                error = failure;
                throw failure;
            } finally {
                long end = System.nanoTime();
                if (error != null && saving.get() != null)
                    saving.set(new CommandFailure(operation, end - start, error));
                if (probe != null)
                    probe.end(
                            end,
                            error == null,
                            operation == SessionOperation.HASH_WRITE
                                    && error != null
                                    && classify(error) == SessionFailure.TIMEOUT);
                if (operation != null) ClaimIngressTiming.sessionOperation(operation, end - start);
            }
        }

        private Object invokeTarget(Object target, Method method, Object[] args) throws Throwable {
            try {
                return method.invoke(target, args);
            } catch (InvocationTargetException failure) {
                throw failure.getCause();
            }
        }
    }

    @Bean
    @ConfigurationProperties("spring.datasource.hikari")
    TimedPool dataSource(DataSourceProperties properties) {
        return properties.initializeDataSourceBuilder().type(TimedPool.class).build();
    }

    public static class TimedPool extends HikariDataSource {
        @Override
        public Connection getConnection() throws SQLException {
            boolean direct = ClaimIngressTiming.awaitingQueueFullConnection();
            if (direct) ClaimIngressTiming.mark(ClaimIngressTiming.Stage.QUEUE_FULL_BORROW);
            var timing = InboxBorrowTiming.current();
            long start = timing != null ? System.nanoTime() : 0;
            Connection connection = null;
            try {
                connection = super.getConnection();
            } finally {
                if (timing != null) timing.borrowed(connection != null, System.nanoTime() - start);
            }
            if (direct) ClaimIngressTiming.mark(ClaimIngressTiming.Stage.QUEUE_FULL_BORROWED);
            return observe(connection);
        }
    }

    public static Connection observe(Connection handle) {
        var timing = InboxBatchTiming.current();
        if (timing == null) return handle;
        try {
            // Connector/J retains the server's PROCESSLIST_ID from the handshake. No extra SQL.
            var mysql = handle.unwrap(JdbcConnection.class);
            if (mysql != null) timing.connected(mysql.getId());
        } catch (SQLException | RuntimeException unavailable) {
            // A missing ID is reported as such. The probe must not fail the transaction.
        }
        return (Connection)
                Proxy.newProxyInstance(
                        InboxTimingProbe.class.getClassLoader(),
                        new Class<?>[] {Connection.class},
                        new TimedConnection(handle, timing));
    }

    private static final class TimedConnection implements InvocationHandler {
        private final Connection handle;
        private final InboxBatchTiming timing;

        TimedConnection(Connection handle, InboxBatchTiming timing) {
            this.handle = handle;
            this.timing = timing;
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
            switch (method.getName()) {
                case "equals":
                    return proxy == args[0];
                case "hashCode":
                    return System.identityHashCode(proxy);
                case "commit":
                    {
                        long start = System.nanoTime();
                        try {
                            handle.commit();
                        } finally {
                            timing.commit(start, System.nanoTime());
                        }
                        return null;
                    }
                case "setAutoCommit":
                    {
                        boolean enabled = (boolean) args[0];
                        long start = System.nanoTime();
                        try {
                            handle.setAutoCommit(enabled);
                        } finally {
                            if (enabled) timing.restore(start, System.nanoTime());
                        }
                        return null;
                    }
                case "close":
                    {
                        long start = System.nanoTime();
                        try {
                            handle.close();
                        } finally {
                            timing.returned(start, System.nanoTime());
                        }
                        return null;
                    }
                default:
                    try {
                        return method.invoke(handle, args);
                    } catch (InvocationTargetException failure) {
                        throw failure.getCause();
                    }
            }
        }
    }
}

package vfload;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Times one successful Hikari checkout and its matching return, even if a different thread closes
 * it.
 */
public final class LeaseTiming {
    public record Sample(String flow, long acquiredEpochMs, long waitNanos, long heldNanos) {}

    @FunctionalInterface
    public interface Checkout {
        Connection get() throws SQLException;
    }

    public static Connection borrow(Checkout checkout, String flow, Consumer<Sample> sink)
            throws SQLException {
        long started = System.nanoTime();
        Connection handle;
        try {
            handle = checkout.get();
        } catch (SQLException error) {
            sink.accept(
                    new Sample(flow, System.currentTimeMillis(), System.nanoTime() - started, -1));
            throw error;
        }
        long acquired = System.nanoTime();
        long epoch = System.currentTimeMillis();
        var reported = new AtomicBoolean();
        return (Connection)
                Proxy.newProxyInstance(
                        LeaseTiming.class.getClassLoader(),
                        new Class<?>[] {Connection.class},
                        (proxy, method, args) -> {
                            try {
                                if (method.getName().equals("equals")) return proxy == args[0];
                                if (method.getName().equals("hashCode"))
                                    return System.identityHashCode(proxy);
                                Object result = method.invoke(handle, args);
                                if (method.getName().equals("close")
                                        && reported.compareAndSet(false, true))
                                    sink.accept(
                                            new Sample(
                                                    flow,
                                                    epoch,
                                                    acquired - started,
                                                    System.nanoTime() - acquired));
                                return result;
                            } catch (InvocationTargetException failure) {
                                throw failure.getCause();
                            }
                        });
    }

    private LeaseTiming() {}
}
